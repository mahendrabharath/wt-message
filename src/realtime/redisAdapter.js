import { Redis } from 'ioredis';
import { createAdapter } from '@socket.io/redis-adapter';
import { config } from '../config/index.js';
import { logger } from '../lib/logger.js';

// Why this exists
// ---------------
// Socket.IO keeps room membership in the MEMORY of one process. With >1
// wt-message instance behind a load balancer, an emit on instance A would
// never reach a socket connected to instance B. The Redis adapter fixes that:
// every emit is published to Redis and all instances relay it to their own
// local sockets. Redis is the shared "nervous system" between instances.
//
// The adapter needs TWO connections: one to PUBLISH, one to SUBSCRIBE
// (a Redis connection in subscribe mode can't run normal commands).

let pubClient = null; // also reused for presence / rate-limiting later

export function redisEnabled() {
  return Boolean(config.redis.url);
}

/** Returns the shared publish client (or null if Redis is disabled). */
export function getRedis() {
  return pubClient;
}

/**
 * Build a Socket.IO adapter backed by Redis. Returns null when REDIS_URL is
 * unset — Socket.IO then falls back to its in-memory adapter (single instance).
 */
export function buildRedisAdapter() {
  if (!redisEnabled()) {
    logger.warn('REDIS_URL not set — running single-instance (in-memory socket adapter)');
    return null;
  }

  pubClient = new Redis(config.redis.url, { lazyConnect: false, maxRetriesPerRequest: null });
  const subClient = pubClient.duplicate();

  for (const [name, c] of [['pub', pubClient], ['sub', subClient]]) {
    c.on('error', (err) => logger.error({ err: err.message, client: name }, 'redis error'));
    c.on('connect', () => logger.info({ client: name }, 'redis connected'));
  }

  return createAdapter(pubClient, subClient);
}

export async function closeRedis() {
  try { await pubClient?.quit(); } catch { /* ignore */ }
}
