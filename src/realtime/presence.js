/**
 * Presence — who is currently connected.
 *
 * A user can have several sockets (multiple devices/tabs), so we REFERENCE-COUNT
 * per user in a single Redis hash (`wtmsg:presence` field userId -> count). A
 * user is "online" while their count > 0. Redis (the shared pubClient from the
 * socket adapter) makes this correct across instances; if Redis is disabled we
 * fall back to an in-memory map (single-instance dev).
 *
 * Counts can leak if a process is hard-killed (decrement never runs). That's a
 * tolerable dev tradeoff; a production hardening would use per-socket keys with
 * a TTL + heartbeat instead of a plain counter.
 */
import { getRedis } from './redisAdapter.js';

const KEY = 'wtmsg:presence';
const mem = new Map(); // fallback when Redis is disabled

export async function markOnline(userId) {
  if (!userId) return;
  const r = getRedis();
  if (r) await r.hincrby(KEY, String(userId), 1);
  else mem.set(String(userId), (mem.get(String(userId)) || 0) + 1);
}

/** Decrement; returns true if the user is now fully offline (no sockets left). */
export async function markOffline(userId) {
  if (!userId) return false;
  const id = String(userId);
  const r = getRedis();
  if (r) {
    const n = await r.hincrby(KEY, id, -1);
    if (n <= 0) { await r.hdel(KEY, id); return true; }
    return false;
  }
  const n = (mem.get(id) || 0) - 1;
  if (n <= 0) { mem.delete(id); return true; }
  mem.set(id, n);
  return false;
}

/** The subset of `userIds` that are currently online. */
export async function onlineAmong(userIds) {
  const ids = [...new Set((userIds || []).map(String))].filter(Boolean);
  if (!ids.length) return [];
  const r = getRedis();
  if (r) {
    const counts = await r.hmget(KEY, ...ids);
    return ids.filter((_, i) => Number(counts[i]) > 0);
  }
  return ids.filter((id) => (mem.get(id) || 0) > 0);
}
