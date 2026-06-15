import { cql } from '../db/cassandra.js';
import { newMessageId, parseMessageId, parseUuid } from '../lib/ids.js';
import * as outbox from './outboxRepo.js';

const P = { prepare: true };
const safeParse = (s) => { try { return JSON.parse(s); } catch { return null; } };

function mapMessage(row) {
  return {
    id: row.message_id.toString(),
    chatId: row.chat_id.toString(),
    clientMsgId: row.client_msg_id,
    senderId: row.sender_id,
    type: row.type,
    body: row.body,
    mediaMeta: row.media_meta ? safeParse(row.media_meta) : null,
    attachments: row.attachments ? safeParse(row.attachments) : null,
    replyTo: row.reply_to ? row.reply_to.toString() : null,
    replyPreview: row.reply_preview ? safeParse(row.reply_preview) : null,
    rootId: row.root_id ? row.root_id.toString() : null,
    editedAt: row.edited_at || null,
    deletedForEveryone: !!row.deleted_for_everyone,
    createdAt: row.created_at,
  };
}

/** Short human text for a message — used for reply previews & inbox last-message. */
export function snippetOf(m) {
  if (m.deletedForEveryone) return 'This message was deleted';
  return m.type === 'text' ? (m.body || '').slice(0, 140) : `[${m.type}]`;
}

export async function getById(chatId, messageId) {
  const cid = parseUuid(chatId);
  const mid = typeof messageId === 'string' ? parseMessageId(messageId) : messageId;
  if (!cid || !mid) return null;
  const r = await cql().execute('SELECT * FROM messages WHERE chat_id=? AND message_id=?', [cid, mid], P);
  return r.rowLength ? mapMessage(r.rows[0]) : null;
}

/**
 * Idempotent send. Reserves (chatId, clientMsgId) via a lightweight transaction;
 * a retried send returns the SAME message instead of creating a duplicate.
 * Returns { message, duplicate }.
 */
export async function sendIdempotent({ chatId, clientMsgId, senderId, type = 'text', body = '', mediaMeta = null, attachments = null, replyTo = null, enqueueEvent = false }) {
  const cid = parseUuid(chatId);
  const msgId = newMessageId();

  const lwt = await cql().execute(
    'INSERT INTO messages_by_client (chat_id, client_msg_id, message_id) VALUES (?,?,?) IF NOT EXISTS',
    [cid, String(clientMsgId), msgId], P);

  if (!lwt.rows[0]['[applied]']) {
    const existing = await getById(chatId, lwt.rows[0].message_id);
    return { message: existing, duplicate: true };
  }

  // Threading: a top-level message is its own root; a reply inherits its parent's
  // root (so a whole comment thread shares one root_id). We also snapshot a small
  // preview of the quoted message so the client renders the reply bubble without
  // a second fetch (and it survives the original being paged out).
  const replyToTu = parseMessageId(replyTo);
  let rootId = msgId;
  let replyPreview = null;
  if (replyToTu) {
    const parent = await getById(chatId, replyToTu);
    rootId = parent?.rootId ? parseMessageId(parent.rootId) : replyToTu;
    if (parent) replyPreview = { messageId: parent.id, senderId: parent.senderId, type: parent.type, snippet: snippetOf(parent) };
  }

  // created_at MUST equal the message id's own embedded time — receipts store the
  // read/delivered cursor as a message_id (timeuuid) and the client decodes it back
  // to a timestamp; a separate `new Date()` here drifts a few ms AHEAD of the uuid's
  // time, so the cursor's own (newest) message would never satisfy createdAt<=readAt
  // and would be stuck on a single ✓. Deriving created_at from msgId removes the skew.
  const now = msgId.getDate();
  const message = mapMessage({
    chat_id: cid, message_id: msgId, client_msg_id: clientMsgId, sender_id: senderId,
    type, body, media_meta: mediaMeta ? JSON.stringify(mediaMeta) : null,
    attachments: attachments ? JSON.stringify(attachments) : null,
    reply_to: replyToTu, reply_preview: replyPreview ? JSON.stringify(replyPreview) : null,
    root_id: rootId, edited_at: null, deleted_for_everyone: false, created_at: now,
  });

  // LOGGED BATCH = atomic across tables. The message row, its thread index, and
  // the outbox event commit together or not at all — so a committed message can
  // never exist without its event waiting to be published.
  const batch = [{
    query: `INSERT INTO messages (chat_id,message_id,client_msg_id,sender_id,type,body,media_meta,attachments,reply_to,reply_preview,root_id,deleted_for_everyone,created_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    params: [cid, msgId, String(clientMsgId), String(senderId), type, body,
      mediaMeta ? JSON.stringify(mediaMeta) : null,
      attachments ? JSON.stringify(attachments) : null, replyToTu,
      replyPreview ? JSON.stringify(replyPreview) : null, rootId, false, now],
  }];
  if (replyToTu) {
    batch.push({ query: 'INSERT INTO replies_by_root (chat_id, root_id, message_id) VALUES (?,?,?)', params: [cid, rootId, msgId] });
  }
  if (enqueueEvent) {
    batch.push(outbox.insertStatement('message.created', String(chatId), {
      type: 'message.created', chatId: message.chatId, message, occurredAt: now.toISOString(),
    }));
  }

  await cql().batch(batch, P);

  return { duplicate: false, message };
}

/** Edit a message's text. Only the original sender may edit. Writes the row +
 *  a message.updated outbox event in one atomic batch (keeps ES in sync). */
export async function editMessage(chatId, messageId, editorId, newBody, { enqueueEvent = false } = {}) {
  const existing = await getById(chatId, messageId);
  if (!existing) { const e = new Error('message not found'); e.status = 404; throw e; }
  if (existing.senderId !== String(editorId)) { const e = new Error('only the sender can edit'); e.status = 403; throw e; }
  if (existing.deletedForEveryone) { const e = new Error('cannot edit a deleted message'); e.status = 409; throw e; }
  if (existing.type !== 'text') { const e = new Error('only text messages can be edited'); e.status = 422; throw e; }

  const now = new Date();
  const message = { ...existing, body: String(newBody ?? ''), editedAt: now };
  const batch = [{
    query: 'UPDATE messages SET body=?, edited_at=? WHERE chat_id=? AND message_id=?',
    params: [message.body, now, parseUuid(chatId), parseMessageId(messageId)],
  }];
  if (enqueueEvent) batch.push(outbox.insertStatement('message.updated', String(chatId), { type: 'message.updated', chatId: existing.chatId, message }));
  await cql().batch(batch, P);
  return message;
}

/** Delete-for-everyone: tombstone the message (clear body + media), keep the row
 *  so ordering/threads stay intact. Only the sender may do it. */
export async function deleteForEveryone(chatId, messageId, actorId, { enqueueEvent = false } = {}) {
  const existing = await getById(chatId, messageId);
  if (!existing) { const e = new Error('message not found'); e.status = 404; throw e; }
  if (existing.senderId !== String(actorId)) { const e = new Error('only the sender can delete for everyone'); e.status = 403; throw e; }

  const now = new Date();
  const message = { ...existing, body: '', mediaMeta: null, attachments: null, deletedForEveryone: true, editedAt: now };
  const batch = [{
    query: 'UPDATE messages SET deleted_for_everyone=true, body=?, media_meta=?, attachments=?, edited_at=? WHERE chat_id=? AND message_id=?',
    params: ['', null, null, now, parseUuid(chatId), parseMessageId(messageId)],
  }];
  if (enqueueEvent) batch.push(outbox.insertStatement('message.deleted', String(chatId), { type: 'message.deleted', chatId: existing.chatId, message }));
  await cql().batch(batch, P);
  return message;
}

/** Count unread for a user = messages newer than their read cursor, excluding
 *  their own, capped (UI shows "cap+"). One bounded single-partition read. */
export async function countUnread(chatId, sinceId, userId, cap = 50) {
  const cid = parseUuid(chatId);
  if (!cid) return 0;
  const r = sinceId
    ? await cql().execute('SELECT sender_id FROM messages WHERE chat_id=? AND message_id > ? LIMIT ?', [cid, parseMessageId(sinceId), cap], P)
    : await cql().execute('SELECT sender_id FROM messages WHERE chat_id=? LIMIT ?', [cid, cap], P);
  return r.rows.filter((x) => x.sender_id !== String(userId)).length;
}

/** Replies under a comment (thread), oldest-first. */
export async function getReplies(chatId, rootId, limit = 200) {
  const cid = parseUuid(chatId);
  const root = parseMessageId(rootId);
  if (!cid || !root) return [];
  const idx = await cql().execute(
    'SELECT message_id FROM replies_by_root WHERE chat_id=? AND root_id=? LIMIT ?', [cid, root, limit], P);
  const ids = idx.rows.map((r) => r.message_id);
  if (!ids.length) return [];
  const r = await cql().execute('SELECT * FROM messages WHERE chat_id=? AND message_id IN ?', [cid, ids], P);
  return r.rows.map(mapMessage).sort((a, b) => a.createdAt - b.createdAt);
}

// --- Reactions: one row per (message, user); re-reacting overwrites ----------
export async function addReaction(chatId, messageId, userId, emoji) {
  await cql().execute('INSERT INTO reactions (chat_id, message_id, user_id, emoji) VALUES (?,?,?,?)',
    [parseUuid(chatId), parseMessageId(messageId), String(userId), emoji], P);
}
export async function removeReaction(chatId, messageId, userId) {
  await cql().execute('DELETE FROM reactions WHERE chat_id=? AND message_id=? AND user_id=?',
    [parseUuid(chatId), parseMessageId(messageId), String(userId)], P);
}
export async function getReactions(chatId, messageId) {
  const r = await cql().execute('SELECT user_id, emoji FROM reactions WHERE chat_id=? AND message_id=?',
    [parseUuid(chatId), parseMessageId(messageId)], P);
  return r.rows.map((x) => ({ userId: x.user_id, emoji: x.emoji }));
}
/** Batch-fetch reactions for many messages in one chat (one multi-partition read).
 *  (chat_id, message_id) is the partition key, so `message_id IN ?` is bounded by
 *  the page size. Returns Map<messageIdString, [{userId, emoji}]>. */
export async function getReactionsFor(chatId, messageIds) {
  const cid = parseUuid(chatId);
  const ids = (messageIds || []).map(parseMessageId).filter(Boolean);
  if (!cid || ids.length === 0) return new Map();
  const r = await cql().execute(
    'SELECT message_id, user_id, emoji FROM reactions WHERE chat_id=? AND message_id IN ?', [cid, ids], P);
  const map = new Map();
  for (const x of r.rows) {
    const k = String(x.message_id);
    if (!map.has(k)) map.set(k, []);
    map.get(k).push({ userId: x.user_id, emoji: x.emoji });
  }
  return map;
}

/** Most recent messages (newest first — DESC clustering). */
export async function getLatest(chatId, limit = 30) {
  const cid = parseUuid(chatId);
  const r = await cql().execute('SELECT * FROM messages WHERE chat_id=? LIMIT ?', [cid, limit], P);
  return r.rows.map(mapMessage);
}

/** History: messages older than `beforeId` (newest first). */
export async function getBefore(chatId, beforeId, limit = 30) {
  const cid = parseUuid(chatId);
  const r = await cql().execute(
    'SELECT * FROM messages WHERE chat_id=? AND message_id < ? LIMIT ?', [cid, parseMessageId(beforeId), limit], P);
  return r.rows.map(mapMessage);
}

/** Reconnect resync: everything NEWER than `sinceId`, oldest-first, capped. */
export async function getSince(chatId, sinceId, limit = 200) {
  const cid = parseUuid(chatId);
  const r = await cql().execute(
    'SELECT * FROM messages WHERE chat_id=? AND message_id > ? ORDER BY message_id ASC LIMIT ?',
    [cid, parseMessageId(sinceId), limit], P);
  return r.rows.map(mapMessage);
}
