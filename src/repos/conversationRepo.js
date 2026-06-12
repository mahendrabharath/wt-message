import { cql } from '../db/cassandra.js';
import { newUuid, parseUuid } from '../lib/ids.js';

const P = { prepare: true };
const directKeyFor = (a, b) => [String(a), String(b)].sort().join(':');

function mapConversation(row) {
  return {
    id: row.chat_id.toString(),
    type: row.type,
    title: row.title || null,
    directKey: row.direct_key || null,   // sorted "emailA:emailB" for direct chats
    access: row.access || (row.type === 'discussion' ? 'open' : 'closed'),
    status: row.status,
    context: { domain: row.context_domain || null, refId: row.context_ref_id || null },
    createdBy: row.created_by,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    lastMessageAt: row.last_message_at || null,
    lastMessage: row.last_message_at
      ? { at: row.last_message_at, preview: row.last_message_preview, senderId: row.last_message_sender }
      : null,
  };
}

export async function getById(chatId) {
  const id = parseUuid(chatId);
  if (!id) return null;
  const r = await cql().execute('SELECT * FROM conversations WHERE chat_id=?', [id], P);
  return r.rowLength ? mapConversation(r.rows[0]) : null;
}

export async function isParticipant(chatId, userId) {
  const id = parseUuid(chatId);
  if (!id) return false;
  const r = await cql().execute(
    'SELECT user_id FROM participants WHERE chat_id=? AND user_id=?', [id, String(userId)], P);
  return r.rowLength > 0;
}

export async function getParticipantIds(chatId) {
  const id = parseUuid(chatId);
  if (!id) return [];
  const r = await cql().execute('SELECT user_id FROM participants WHERE chat_id=?', [id], P);
  return r.rows.map((x) => x.user_id);
}

/** Create or return the existing 1:1 chat for two users (domain has authorized them). */
export async function createDirectChat(a, b, context = {}, createdBy = null) {
  const dk = directKeyFor(a, b);
  const found = await cql().execute('SELECT chat_id FROM direct_index WHERE direct_key=?', [dk], P);
  if (found.rowLength) return found.rows[0].chat_id.toString();

  const chatId = newUuid();
  const now = new Date();

  // Reserve the direct_key via LWT so a concurrent create can't make two chats.
  const idx = await cql().execute(
    'INSERT INTO direct_index (direct_key, chat_id) VALUES (?,?) IF NOT EXISTS', [dk, chatId], P);
  if (!idx.rows[0]['[applied]']) return idx.rows[0].chat_id.toString();

  await cql().execute(
    `INSERT INTO conversations (chat_id,type,status,direct_key,context_domain,context_ref_id,created_by,created_at,updated_at)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    [chatId, 'direct', 'active', dk, context.domain || null, context.refId || null, createdBy ? String(createdBy) : String(a), now, now], P);

  for (const uid of [String(a), String(b)]) {
    await cql().execute(
      'INSERT INTO participants (chat_id,user_id,role,joined_at) VALUES (?,?,?,?)', [chatId, uid, 'member', now], P);
    await cql().execute(
      'INSERT INTO conversations_by_user (user_id,chat_id,last_message_at) VALUES (?,?,?)', [uid, chatId, now], P);
  }
  return chatId.toString();
}

// --- Groups: same primitive as direct, just N participants + a title ---------
// Note: Cassandra has no multi-table transaction, so creating a group is several
// separate writes (conversation + one row per member in `participants` and
// `conversations_by_user`). That's fine here — chat membership is eventually
// consistent; we don't need bank-style all-or-nothing. For stricter atomicity
// you'd use a LOGGED BATCH, at a performance cost.
export async function createGroupChat(creatorId, memberIds, title, context = {}) {
  const chatId = newUuid();
  const now = new Date();
  const members = [...new Set([String(creatorId), ...memberIds.map(String)])];
  await cql().execute(
    `INSERT INTO conversations (chat_id,type,status,title,context_domain,context_ref_id,created_by,created_at,updated_at)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    [chatId, 'group', 'active', title || null, context.domain || null, context.refId || null, String(creatorId), now, now], P);
  for (const uid of members) {
    const role = uid === String(creatorId) ? 'admin' : 'member';
    await cql().execute('INSERT INTO participants (chat_id,user_id,role,joined_at) VALUES (?,?,?,?)', [chatId, uid, role, now], P);
    await cql().execute('INSERT INTO conversations_by_user (user_id,chat_id,last_message_at) VALUES (?,?,?)', [uid, chatId, now], P);
  }
  return chatId.toString();
}

/** Find-or-create a GROUP chat keyed by its context (domain, refId) — the group
 *  it belongs to. Like getOrCreateDiscussion but type='group' with a real
 *  participant set: the creator is added as admin. Indexing by context makes
 *  "the chat for group G" a single idempotent lookup, so membership sync never
 *  forks a second chat for the same group. */
export async function getOrCreateGroupChat(context = {}, createdBy = null, title = null) {
  const domain = String(context.domain || '');
  const refId = String(context.refId || '');
  if (!domain || !refId) throw Object.assign(new Error('context {domain, refId} required'), { status: 400 });

  const found = await cql().execute(
    'SELECT chat_id FROM conversation_by_context WHERE context_domain=? AND context_ref_id=?', [domain, refId], P);
  if (found.rowLength) return found.rows[0].chat_id.toString();

  const chatId = newUuid();
  const now = new Date();
  // LWT so two concurrent "open the group chat" calls can't create two chats.
  const idx = await cql().execute(
    'INSERT INTO conversation_by_context (context_domain, context_ref_id, chat_id) VALUES (?,?,?) IF NOT EXISTS',
    [domain, refId, chatId], P);
  if (!idx.rows[0]['[applied]']) return idx.rows[0].chat_id.toString();

  await cql().execute(
    `INSERT INTO conversations (chat_id,type,status,title,context_domain,context_ref_id,created_by,created_at,updated_at)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    [chatId, 'group', 'active', title || null, domain, refId, createdBy ? String(createdBy) : null, now, now], P);
  if (createdBy) {
    await cql().execute('INSERT INTO participants (chat_id,user_id,role,joined_at) VALUES (?,?,?,?)', [chatId, String(createdBy), 'admin', now], P);
    await cql().execute('INSERT INTO conversations_by_user (user_id,chat_id,last_message_at) VALUES (?,?,?)', [String(createdBy), chatId, now], P);
  }
  return chatId.toString();
}

export async function setTitle(chatId, title) {
  const id = parseUuid(chatId);
  await cql().execute('UPDATE conversations SET title=?, updated_at=? WHERE chat_id=?', [title || null, new Date(), id], P);
}

export async function addParticipant(chatId, userId, role = 'member') {
  const id = parseUuid(chatId);
  const now = new Date();
  await cql().execute('INSERT INTO participants (chat_id,user_id,role,joined_at) VALUES (?,?,?,?)', [id, String(userId), role, now], P);
  await cql().execute('INSERT INTO conversations_by_user (user_id,chat_id,last_message_at) VALUES (?,?,?)', [String(userId), id, now], P);
}

export async function removeParticipant(chatId, userId) {
  const id = parseUuid(chatId);
  await cql().execute('DELETE FROM participants WHERE chat_id=? AND user_id=?', [id, String(userId)], P);
  await cql().execute('DELETE FROM conversations_by_user WHERE user_id=? AND chat_id=?', [String(userId), id], P);
}

export async function getRole(chatId, userId) {
  const id = parseUuid(chatId);
  if (!id) return null;
  const r = await cql().execute('SELECT role FROM participants WHERE chat_id=? AND user_id=?', [id, String(userId)], P);
  return r.rowLength ? r.rows[0].role : null;
}

// --- Discussions: ONE thread per entity (event/community), OPEN access -------
// No participant rows (a community can have 100k members — we don't list them).
// Membership/authorization is the DOMAIN's job; messaging just stores the thread
// keyed by its context. conversation_by_context makes "the thread for event E"
// a single point lookup.
export async function getOrCreateDiscussion(context = {}, createdBy = null) {
  const domain = String(context.domain || '');
  const refId = String(context.refId || '');
  if (!domain || !refId) throw Object.assign(new Error('context {domain, refId} required'), { status: 400 });

  const found = await cql().execute(
    'SELECT chat_id FROM conversation_by_context WHERE context_domain=? AND context_ref_id=?', [domain, refId], P);
  if (found.rowLength) return found.rows[0].chat_id.toString();

  const chatId = newUuid();
  const now = new Date();
  // LWT so two concurrent "first comment" calls don't create two threads.
  const idx = await cql().execute(
    'INSERT INTO conversation_by_context (context_domain, context_ref_id, chat_id) VALUES (?,?,?) IF NOT EXISTS',
    [domain, refId, chatId], P);
  if (!idx.rows[0]['[applied]']) return idx.rows[0].chat_id.toString();

  await cql().execute(
    `INSERT INTO conversations (chat_id,type,status,access,context_domain,context_ref_id,created_by,created_at,updated_at)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    [chatId, 'discussion', 'active', 'open', domain, refId, createdBy ? String(createdBy) : null, now, now], P);
  return chatId.toString();
}

export async function listForUser(userId) {
  const r = await cql().execute(
    'SELECT chat_id FROM conversations_by_user WHERE user_id=?', [String(userId)], P);
  const ids = r.rows.map((x) => x.chat_id);
  if (!ids.length) return [];
  const cr = await cql().execute('SELECT * FROM conversations WHERE chat_id IN ?', [ids], P);
  return cr.rows.map(mapConversation)
    .sort((x, y) => (y.lastMessageAt?.getTime() || 0) - (x.lastMessageAt?.getTime() || 0));
}

export async function bumpLastMessage(chatId, { preview, senderId, at }, participantIds) {
  const id = parseUuid(chatId);
  await cql().execute(
    'UPDATE conversations SET last_message_at=?, last_message_preview=?, last_message_sender=?, updated_at=? WHERE chat_id=?',
    [at, preview, String(senderId), at, id], P);
  for (const uid of participantIds) {
    await cql().execute(
      'UPDATE conversations_by_user SET last_message_at=? WHERE user_id=? AND chat_id=?', [at, uid, id], P);
  }
}

export async function setReadCursor(chatId, userId, lastReadId) {
  const id = parseUuid(chatId);
  await cql().execute(
    'UPDATE participants SET last_read_id=? WHERE chat_id=? AND user_id=?', [lastReadId, id, String(userId)], P);
}

/** A user's last-read message id in a chat (null if none) — drives unread counts. */
export async function getReadCursor(chatId, userId) {
  const id = parseUuid(chatId);
  if (!id) return null;
  const r = await cql().execute(
    'SELECT last_read_id FROM participants WHERE chat_id=? AND user_id=?', [id, String(userId)], P);
  return r.rowLength ? r.rows[0].last_read_id : null;
}

export async function setDeliveredCursor(chatId, userId, lastDeliveredId) {
  const id = parseUuid(chatId);
  await cql().execute(
    'UPDATE participants SET last_delivered_id=? WHERE chat_id=? AND user_id=?', [lastDeliveredId, id, String(userId)], P);
}

/** Each participant's read/delivered cursor as ms timestamps (decoded from the
 *  timeuuid). Lets a client paint correct ✓/✓✓ ticks on chat load, not just from
 *  live events. 0 = no cursor yet. */
export async function getReceipts(chatId) {
  const id = parseUuid(chatId);
  if (!id) return [];
  const r = await cql().execute(
    'SELECT user_id, last_read_id, last_delivered_id FROM participants WHERE chat_id=?', [id], P);
  return r.rows.map((x) => ({
    userId: x.user_id,
    readAt: x.last_read_id ? x.last_read_id.getDate().getTime() : 0,
    deliveredAt: x.last_delivered_id ? x.last_delivered_id.getDate().getTime() : 0,
  }));
}

export async function setStatus(chatId, status) {
  const id = parseUuid(chatId);
  await cql().execute(
    'UPDATE conversations SET status=?, updated_at=? WHERE chat_id=?', [status, new Date(), id], P);
}
