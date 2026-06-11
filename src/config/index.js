import dotenv from 'dotenv';
dotenv.config();

const list = (v, d) => (v ? v.split(',').map((s) => s.trim()).filter(Boolean) : d);

export const config = {
  env: process.env.NODE_ENV || 'development',
  port: Number(process.env.PORT || 6010),

  // ScyllaDB / Cassandra (CQL)
  cassandra: {
    contactPoints: list(process.env.CASSANDRA_CONTACT_POINTS, ['127.0.0.1']),
    localDataCenter: process.env.CASSANDRA_LOCAL_DC || 'datacenter1',
    keyspace: process.env.CASSANDRA_KEYSPACE || 'wt_message',
  },

  // Elasticsearch (message search index)
  elasticsearch: {
    node: process.env.ELASTICSEARCH_NODE || 'http://127.0.0.1:9200',
    index: process.env.ELASTICSEARCH_INDEX || 'messages',
  },

  // Redis — Socket.IO cross-instance adapter. Empty/unset = single-instance
  // mode (adapter disabled, emits stay local). Set REDIS_URL to scale out.
  redis: {
    url: process.env.REDIS_URL || '',
  },

  // RabbitMQ — durable event backbone. Empty/unset = events disabled (side
  // effects run inline, as in P1). Set RABBITMQ_URL to turn the backbone on.
  rabbitmq: {
    url: process.env.RABBITMQ_URL || '',
    exchange: process.env.RABBITMQ_EXCHANGE || 'wt.messaging',
  },

  // Outbox relay: number of shards (spreads outbox writes) and how often the
  // relay polls for pending events when idle.
  outbox: {
    shards: Number(process.env.OUTBOX_SHARDS || 8),
    pollMs: Number(process.env.OUTBOX_POLL_MS || 200),
    batchSize: Number(process.env.OUTBOX_BATCH || 100),
  },

  // Notifier worker: where to deliver push notifications. Empty = log only
  // (stub). In prod this points at the notifications service / push gateway.
  notifications: {
    webhookUrl: process.env.NOTIFY_WEBHOOK_URL || '',
  },

  // Identifies this process in logs / presence (each instance is unique).
  instanceId: process.env.INSTANCE_ID || `inst-${process.pid}`,

  // Same secret the auth service/gateway signs with — so user tokens validate here.
  jwtSecret: (process.env.JWT_SECRET || 'your-super-secret-jwt-key-for-development-only').trim(),
  // Accept tokens signed by ANY of these secrets (comma-separated JWT_SECRETS).
  // Lets one service trust both the real auth/gateway secret AND a dev/test secret
  // without re-signing. Falls back to the single JWT_SECRET.
  jwtSecrets: (process.env.JWT_SECRETS || process.env.JWT_SECRET || 'your-super-secret-jwt-key-for-development-only')
    .split(',').map((s) => s.trim()).filter(Boolean),
  socketAuthEnforced: process.env.SOCKET_AUTH_ENFORCED !== 'false',
  // Socket.IO mount path. Behind the gateway this becomes /messaging-socket so it
  // doesn't collide with wtb's /socket.io route.
  socketPath: process.env.SOCKET_PATH || '/socket.io',
  internalSecret: process.env.INTERNAL_SERVICE_SECRET || '',
};

export const isProd = config.env === 'production';
