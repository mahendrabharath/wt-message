import { cql } from '../db/cassandra.js';
import { config } from '../config/index.js';
import { newMessageId } from '../lib/ids.js';

const P = { prepare: true };

// Spread outbox rows across N shards (avoids a single hot partition), but keep
// all events for one chat on the SAME shard so they publish in order.
export function shardFor(key) {
  const s = String(key);
  let h = 0;
  for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) | 0;
  return Math.abs(h) % config.outbox.shards;
}

/**
 * Build a CQL statement (for inclusion in a LOGGED BATCH) that appends one event
 * to the outbox. Returning the statement — instead of executing — is what lets
 * the caller write the message and the event ATOMICALLY in one batch.
 */
export function insertStatement(type, shardKey, payload) {
  return {
    query: 'INSERT INTO outbox (shard, event_id, type, payload) VALUES (?,?,?,?)',
    params: [shardFor(shardKey), newMessageId(), type, JSON.stringify(payload)],
  };
}

/** Relay: read the oldest pending events on a shard (clustering is ASC = FIFO). */
export async function fetchPending(shard, limit = 100) {
  const r = await cql().execute(
    'SELECT shard, event_id, type, payload FROM outbox WHERE shard=? LIMIT ?', [shard, limit], P);
  return r.rows.map((row) => ({
    shard: row.shard,
    eventId: row.event_id,
    type: row.type,
    payload: JSON.parse(row.payload),
  }));
}

/** Relay: drop an event once the broker has confirmed it. */
export async function remove(shard, eventId) {
  await cql().execute('DELETE FROM outbox WHERE shard=? AND event_id=?', [shard, eventId], P);
}

/**
 * Pending-event backlog across all shards. A healthy system hovers near 0; a
 * growing number means the relay is behind or the broker is down — a key signal
 * to surface on /health. Each count is single-partition (cheap).
 */
export async function backlog() {
  let total = 0;
  for (let s = 0; s < config.outbox.shards; s++) {
    const r = await cql().execute('SELECT COUNT(*) AS c FROM outbox WHERE shard=?', [s], P);
    total += Number(r.rows[0].c);
  }
  return total;
}
