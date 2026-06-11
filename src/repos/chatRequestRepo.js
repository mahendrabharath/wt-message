import { cql } from '../db/cassandra.js';

const P = { prepare: true };

export async function createRequest(from, to, message = '', context = {}) {
  const now = new Date();
  await cql().execute(
    `INSERT INTO chat_requests (from_user,to_user,status,message,context_domain,context_ref_id,created_at,updated_at)
     VALUES (?,?,?,?,?,?,?,?)`,
    [String(from), String(to), 'pending', message, context.domain || null, context.refId || null, now, now], P);
  await cql().execute(
    'INSERT INTO chat_requests_by_recipient (to_user,created_at,from_user,status) VALUES (?,?,?,?)',
    [String(to), now, String(from), 'pending'], P);
  return { from: String(from), to: String(to), status: 'pending', createdAt: now };
}

export async function listForRecipient(to) {
  const r = await cql().execute(
    'SELECT to_user,created_at,from_user,status FROM chat_requests_by_recipient WHERE to_user=?', [String(to)], P);
  return r.rows.map((x) => ({ from: x.from_user, to: x.to_user, status: x.status, createdAt: x.created_at }));
}

export async function updateStatus(from, to, status) {
  const now = new Date();
  // The request lives in TWO tables (by-sender + by-recipient). Cassandra won't
  // sync them for us, so we update BOTH. The recipient-view copy is keyed by
  // created_at (a clustering column) — look it up, then update both atomically.
  const cur = await cql().execute(
    'SELECT created_at FROM chat_requests WHERE from_user=? AND to_user=?', [String(from), String(to)], P);
  if (!cur.rowLength) { const e = new Error('request not found'); e.status = 404; throw e; }

  await cql().batch([
    { query: 'UPDATE chat_requests SET status=?, updated_at=? WHERE from_user=? AND to_user=?',
      params: [status, now, String(from), String(to)] },
    { query: 'UPDATE chat_requests_by_recipient SET status=? WHERE to_user=? AND created_at=? AND from_user=?',
      params: [status, String(to), cur.rows[0].created_at, String(from)] },
  ], P);
}
