import * as convo from '../repos/conversationRepo.js';
import * as msg from '../repos/messageRepo.js';
import { indexMessage, deleteFromIndex, es, ES_INDEX } from '../db/elasticsearch.js';
import { emitToChat, emitToUser } from '../realtime/socket.js';
import { amqpEnabled } from '../events/amqp.js';
import { parseMessageId, newUuid } from '../lib/ids.js';
import { logger } from '../lib/logger.js';

const previewOf = (m) => msg.snippetOf(m);

export const createDirect = (a, b, context = {}, createdBy = null) =>
  convo.createDirectChat(a, b, context, createdBy);

/** Inbox: each conversation annotated with the caller's unread count. */
export async function listConversations(userId) {
  const convs = await convo.listForUser(userId);
  return Promise.all(convs.map(async (c) => {
    const cursor = await convo.getReadCursor(c.id, userId);
    const unreadCount = await msg.countUnread(c.id, cursor, userId, 50);
    // For a 1:1, expose the OTHER participant (derived from the email pair) so the
    // client can render "chat with X" without a separate participant fetch.
    let otherUserId = null;
    if (c.type === 'direct' && c.directKey) {
      const parts = c.directKey.split(':');
      otherUserId = parts.find((e) => e !== String(userId)) || parts[0] || null;
    }
    return { ...c, unreadCount, otherUserId };
  }));
}

// --- Groups ------------------------------------------------------------------
/** Post a system message ("X added Y") — just a normal message with type:system. */
async function postSystem(chatId, actorId, text) {
  const { message } = await msg.sendIdempotent({ chatId, clientMsgId: `sys-${newUuid()}`, senderId: actorId, type: 'system', body: text, enqueueEvent: amqpEnabled() });
  const participantIds = await convo.getParticipantIds(chatId);
  await convo.bumpLastMessage(chatId, { preview: text, senderId: actorId, at: message.createdAt }, participantIds);
  emitToChat(chatId, 'message.new', { message });
  return message;
}

export async function createGroup(creatorId, memberIds, title, context = {}) {
  const chatId = await convo.createGroupChat(creatorId, memberIds, title, context);
  await postSystem(chatId, creatorId, `${creatorId} created the group`);
  return chatId;
}

export async function addMember(chatId, actorId, newUserId) {
  await convo.addParticipant(chatId, newUserId, 'member');
  await postSystem(chatId, actorId, `${actorId} added ${newUserId}`);
}

/**
 * Idempotently bind a wt-message GROUP chat to an external group (domain+refId)
 * and reconcile its participants to EXACTLY match `participants` (+ the actor).
 * Called by the client when opening a group chat AND by wtgroups on any
 * membership change — same call, fully convergent. Returns the chat id.
 */
export async function syncGroupChat({ refId, domain = 'group', title, participants = [], actorId, prune = true }) {
  const chatId = await convo.getOrCreateGroupChat({ domain, refId }, actorId, title);
  const desired = new Set([actorId, ...participants].map(String).filter(Boolean));
  const current = new Set((await convo.getParticipantIds(chatId)).map(String));

  for (const uid of desired) {
    if (!current.has(uid)) { await convo.addParticipant(chatId, uid, 'member'); await postSystem(chatId, actorId, `${uid} joined`); }
  }
  // prune=false (client open): the caller only has a partial member page, so we
  // must NOT remove anyone. prune=true (wtgroups, authoritative full list):
  // reconcile both ways so members who left lose access.
  if (prune) {
    for (const uid of current) {
      if (!desired.has(uid)) { await convo.removeParticipant(chatId, uid); await postSystem(chatId, actorId, `${uid} left`); }
    }
  }
  if (title) await convo.setTitle(chatId, title);
  return chatId;
}

export async function removeMember(chatId, actorId, userId) {
  await convo.removeParticipant(chatId, userId);
  await postSystem(chatId, actorId, `${userId} was removed`);
}

export async function sendMessage({ chatId, senderId, clientMsgId, type, body, mediaMeta, attachments, replyTo }) {
  const conv = await convo.getById(chatId);
  if (!conv) { const e = new Error('chat not found'); e.status = 404; throw e; }
  if (conv.status === 'blocked' || conv.status === 'closed') {
    const e = new Error('This conversation is no longer available.'); e.status = 403; throw e;
  }

  const eventsOn = amqpEnabled();
  const { message, duplicate } = await msg.sendIdempotent({ chatId, clientMsgId, senderId, type, body, mediaMeta, attachments, replyTo, enqueueEvent: eventsOn });

  if (!duplicate) {
    const participantIds = await convo.getParticipantIds(chatId);
    await convo.bumpLastMessage(chatId, { preview: previewOf(message), senderId, at: message.createdAt }, participantIds);
    // Durable side-effects (ES index, notifications) travel via the outbox →
    // RabbitMQ → workers when the backbone is on. Only fall back to inline
    // indexing when it's off, so we never do the work twice.
    if (!eventsOn) {
      indexMessage({ chatId, messageId: message.id, type: message.type, body: message.body, createdAt: message.createdAt });
    }
    // Realtime fan-out is ALWAYS inline (low latency, cross-instance via Redis) —
    // it's a separate path from the durable event backbone.
    emitToChat(chatId, 'message.new', { message });
    // Inbox/app-wide fan-out: reach each participant's user room (even if they're
    // NOT in the chat) so their inbox updates + they can ack delivery / show a banner.
    const inbox = { chatId, message, preview: previewOf(message) };
    for (const pid of participantIds) emitToUser(pid, 'message.inbox', inbox);
  }
  return { message, duplicate };
}

export async function getMessages(chatId, { before, since, limit = 30 } = {}) {
  const list = since
    ? await msg.getSince(chatId, since, Math.min(Number(limit) || 200, 500))
    : before
      ? await msg.getBefore(chatId, before, Math.min(Number(limit) || 30, 100))
      : await msg.getLatest(chatId, Math.min(Number(limit) || 30, 100));
  // Enrich with reactions in ONE batched read so they render on load (reactions
  // live in a separate table, not on the message row).
  if (list.length) {
    const rx = await msg.getReactionsFor(chatId, list.map((m) => m.id));
    for (const m of list) m.reactions = rx.get(m.id) || [];
  }
  return list;
}

export async function markRead(chatId, userId, upToId) {
  const tu = parseMessageId(upToId);
  if (tu) await convo.setReadCursor(chatId, userId, tu);
  logger.info({ chatId, userId, upToId, cursorSet: !!tu }, 'receipt:read — cursor advanced + status.update emitted');
  emitToChat(chatId, 'status.update', { chatId, userId, status: 'read', upToId });
}

export async function markDelivered(chatId, userId, upToId) {
  const tu = parseMessageId(upToId);
  if (tu) await convo.setDeliveredCursor(chatId, userId, tu);
  logger.info({ chatId, userId, upToId, cursorSet: !!tu }, 'receipt:delivered — cursor advanced + status.update emitted');
  emitToChat(chatId, 'status.update', { chatId, userId, status: 'delivered', upToId });
}

/** The peer's read/delivered progress (for MY ticks). 1:1 = the one other party;
 *  group = "by ALL others" (MIN), so blue ✓✓ means everyone read. */
export async function getReceipts(chatId, selfUserId) {
  const parts = await convo.getReceipts(chatId);
  const others = parts.filter((p) => p.userId !== String(selfUserId));
  if (others.length === 0) return { readAt: 0, deliveredAt: 0 };
  return {
    readAt: Math.min(...others.map((o) => o.readAt)),
    deliveredAt: Math.min(...others.map((o) => o.deliveredAt)),
  };
}

/** Edit message text (sender-only). Re-syncs search + broadcasts message.update. */
export async function editMessage(chatId, messageId, editorId, body) {
  const conv = await convo.getById(chatId);
  if (!conv) { const e = new Error('chat not found'); e.status = 404; throw e; }
  const eventsOn = amqpEnabled();
  const message = await msg.editMessage(chatId, messageId, editorId, body, { enqueueEvent: eventsOn });
  if (!eventsOn && message.type !== 'system') {
    indexMessage({ chatId, messageId: message.id, type: message.type, body: message.body, createdAt: message.createdAt });
  }
  emitToChat(chatId, 'message.update', { message });
  return message;
}

/** Delete-for-everyone (sender-only). Removes from search + broadcasts message.delete. */
export async function deleteMessage(chatId, messageId, actorId) {
  const conv = await convo.getById(chatId);
  if (!conv) { const e = new Error('chat not found'); e.status = 404; throw e; }
  const eventsOn = amqpEnabled();
  const message = await msg.deleteForEveryone(chatId, messageId, actorId, { enqueueEvent: eventsOn });
  if (!eventsOn) deleteFromIndex(chatId, messageId);
  emitToChat(chatId, 'message.delete', { message });
  return message;
}

export const blockChat = (chatId) => convo.setStatus(chatId, 'blocked');

// --- Discussions / comments (entity threads) ---------------------------------
export const getOrCreateDiscussion = (context, createdBy) => convo.getOrCreateDiscussion(context, createdBy);
export const getThreadReplies = (chatId, rootId) => msg.getReplies(chatId, rootId);

// --- Reactions ---------------------------------------------------------------
export async function addReaction(chatId, messageId, userId, emoji) {
  if (!emoji) return;
  await msg.addReaction(chatId, messageId, userId, emoji);
  emitToChat(chatId, 'reaction.update', { chatId, messageId, userId, emoji, op: 'add' });
}
export async function removeReaction(chatId, messageId, userId) {
  await msg.removeReaction(chatId, messageId, userId);
  emitToChat(chatId, 'reaction.update', { chatId, messageId, userId, op: 'remove' });
}
export const getReactions = (chatId, messageId) => msg.getReactions(chatId, messageId);

export async function searchMessages(chatId, q, limit = 20) {
  if (!q) return [];
  try {
    const r = await es.search({
      index: ES_INDEX,
      size: limit,
      query: { bool: { filter: [{ term: { chatId: String(chatId) } }], must: [{ match: { body: q } }] } },
    });
    return r.hits.hits.map((h) => h._source);
  } catch {
    return [];
  }
}
