import express from 'express';
import pinoHttp from 'pino-http';
import { logger } from './lib/logger.js';
import healthRoutes from './routes/health.js';
import chatRoutes from './routes/chats.js';
import discussionRoutes from './routes/discussions.js';
import internalRoutes from './routes/internal.js';

export function buildApp() {
  const app = express();
  app.use(pinoHttp({ logger }));
  app.use(express.json({ limit: '1mb' }));

  // Routes — public API is namespaced under /api/wt-message (the service name) so
  // the gateway maps one prefix and it never collides with the legacy /api/chats
  // (wtb).
  app.use('/api/wt-message', healthRoutes);              // GET /api/wt-message/health
  app.use('/api/wt-message/chats', chatRoutes);          // DMs & groups (user JWT + participant gate)
  app.use('/api/wt-message/discussions', discussionRoutes); // event/community threads (user JWT, open access)
  app.use('/internal', internalRoutes);                 // service-to-service (shared secret; not public)

  // 404
  app.use((_req, res) => res.status(404).json({ error: 'Not Found' }));

  // Error handler
  app.use((err, _req, res, _next) => {
    logger.error({ err: err.message }, 'unhandled error');
    res.status(err.status || 500).json({ error: 'Internal Server Error' });
  });

  return app;
}
