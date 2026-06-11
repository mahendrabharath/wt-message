import { Router } from 'express';
import { isCassandraReady } from '../db/cassandra.js';
import { isEsReady } from '../db/elasticsearch.js';
import { getRedis, redisEnabled } from '../realtime/redisAdapter.js';
import { amqpEnabled } from '../events/amqp.js';
import * as outbox from '../repos/outboxRepo.js';

const router = Router();

router.get('/health', async (_req, res) => {
  const cassandra = isCassandraReady();
  const elasticsearch = isEsReady();

  // Redis backs cross-instance sockets. 'disabled' = single-instance mode.
  const redis = !redisEnabled() ? 'disabled' : (getRedis()?.status === 'ready' ? 'connected' : 'down');

  // Outbox backlog is the health of the durable pipeline: ~0 = flowing, rising =
  // relay behind / broker down. Best-effort so health never hard-fails on it.
  let outboxBacklog = null;
  if (cassandra && amqpEnabled()) {
    try { outboxBacklog = await outbox.backlog(); } catch { outboxBacklog = 'unknown'; }
  }

  res.status(cassandra ? 200 : 503).json({
    service: 'wt-message',
    status: cassandra ? 'ok' : 'degraded',
    cassandra: cassandra ? 'connected' : 'down',
    elasticsearch: elasticsearch ? 'connected' : 'down',
    redis,
    events: amqpEnabled() ? 'enabled' : 'disabled',
    outboxBacklog, // queue depth lives in the RabbitMQ management UI (:15672)
    uptime: Math.round(process.uptime()),
  });
});

export default router;
