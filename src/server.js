import { createServer } from 'http';
import { Server } from 'socket.io';
import { config } from './config/index.js';
import { logger } from './lib/logger.js';
import { connectCassandra } from './db/cassandra.js';
import { connectElasticsearch } from './db/elasticsearch.js';
import { buildApp } from './app.js';
import { setupSocket } from './realtime/socket.js';
import { buildRedisAdapter, closeRedis } from './realtime/redisAdapter.js';

async function start() {
  // Cassandra must be ready before we accept traffic (schema + queries depend on it).
  await connectCassandra();
  // Elasticsearch is best-effort (search degrades gracefully if down).
  connectElasticsearch();

  const app = buildApp();
  const httpServer = createServer(app);

  const io = new Server(httpServer, {
    cors: { origin: '*', methods: ['GET', 'POST'] },
    transports: ['websocket', 'polling'],
    path: config.socketPath,
  });

  // Cross-instance realtime: if Redis is configured, every emit reaches sockets
  // on ALL instances. Without it, Socket.IO stays in-memory (single instance).
  const adapter = buildRedisAdapter();
  if (adapter) io.adapter(adapter);

  setupSocket(io);

  httpServer.listen(config.port, '0.0.0.0', () => {
    logger.info(
      { instance: config.instanceId, redis: Boolean(adapter) },
      `wt-message listening on :${config.port} (${config.env})`,
    );
  });

  // Graceful shutdown so the LB stops routing here before we drop sockets.
  const shutdown = async (sig) => {
    logger.info({ sig }, 'shutting down');
    io.close();
    httpServer.close();
    await closeRedis();
    process.exit(0);
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

start().catch((e) => {
  logger.error({ err: e.message }, 'failed to start wt-message');
  process.exit(1);
});
