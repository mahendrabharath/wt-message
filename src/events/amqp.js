import amqp from 'amqplib';
import { config } from '../config/index.js';
import { logger } from '../lib/logger.js';
import { assertTopology, EXCHANGE } from './topology.js';

// Thin AMQP wrapper: one shared connection, a lazily-created CONFIRM channel for
// publishing (so we only treat a publish as done once the broker acks it), and a
// consume() helper that wires prefetch + ack/nack→DLQ for workers.

let connection = null;
let pubChannel = null; // confirm channel for publishing
let connecting = null;
let shuttingDown = false;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function amqpEnabled() {
  return Boolean(config.rabbitmq.url);
}

// Connect with retry/backoff. A broker that is down (or restarting) is a normal,
// recoverable condition — we keep trying instead of crashing the worker.
async function ensureConnection() {
  if (connection) return connection;
  if (connecting) return connecting;
  connecting = (async () => {
    let delay = 500;
    for (;;) {
      try {
        const conn = await amqp.connect(config.rabbitmq.url);
        conn.on('error', (err) => logger.error({ err: err.message }, 'amqp connection error'));
        conn.on('close', () => {
          if (!shuttingDown) logger.warn('amqp connection closed — will reconnect on demand');
          connection = null; pubChannel = null;
        });
        connection = conn;
        logger.info('amqp connected');
        return conn;
      } catch (err) {
        logger.warn({ err: err.message, retryMs: delay }, 'amqp connect failed — retrying');
        await sleep(delay);
        delay = Math.min(delay * 2, 10000); // exponential backoff, capped at 10s
      }
    }
  })();
  try { return await connecting; } finally { connecting = null; }
}

/** Connect + declare topology up front (call once at startup). */
export async function connectAmqp() {
  const conn = await ensureConnection();
  const ch = await conn.createChannel();
  await assertTopology(ch);
  await ch.close();
  return conn;
}

async function getPublishChannel() {
  if (pubChannel) return pubChannel;
  const conn = await ensureConnection();
  pubChannel = await conn.createConfirmChannel();
  await assertTopology(pubChannel);
  pubChannel.on('close', () => { pubChannel = null; });
  return pubChannel;
}

/**
 * Publish an event and RESOLVE ONLY when the broker confirms it persisted.
 * `payload` is a plain object; stored as persistent JSON.
 */
export async function publishEvent(routingKey, payload) {
  const ch = await getPublishChannel();
  const body = Buffer.from(JSON.stringify(payload));
  await new Promise((resolve, reject) => {
    ch.publish(EXCHANGE, routingKey, body, { persistent: true, contentType: 'application/json' },
      (err) => (err ? reject(err) : resolve()));
  });
}

/**
 * Consume a queue. `handler(payload, raw)` may be async; on success the message
 * is acked, on throw it is nacked WITHOUT requeue → routed to the queue's DLQ.
 * Returns the channel so callers can close it on shutdown.
 */
export async function consume(queueName, handler, { prefetch = 20 } = {}) {
  // (Re)establish the consumer. If the channel/connection drops (e.g. the broker
  // restarts), we wait for a fresh connection and subscribe again — so a worker
  // survives broker blips without being restarted.
  async function start() {
    const conn = await ensureConnection();
    const ch = await conn.createChannel();
    await assertTopology(ch);
    await ch.prefetch(prefetch);
    ch.on('close', () => { if (!shuttingDown) { logger.warn({ queue: queueName }, 'consumer channel closed — resubscribing'); setTimeout(() => start().catch(() => {}), 1000); } });
    ch.on('error', (err) => logger.error({ err: err.message, queue: queueName }, 'consumer channel error'));
    await ch.consume(queueName, async (msg) => {
      if (!msg) return;
      try {
        const payload = JSON.parse(msg.content.toString());
        await handler(payload, msg);
        ch.ack(msg);
      } catch (err) {
        logger.error({ err: err.message, queue: queueName }, 'consumer failed → DLQ');
        try { ch.nack(msg, false, false); } catch { /* channel may be gone */ }
      }
    });
    logger.info({ queue: queueName, prefetch }, 'consuming');
  }
  await start();
}

export async function closeAmqp() {
  shuttingDown = true; // suppress reconnect attempts during shutdown
  try { await pubChannel?.close(); } catch { /* ignore */ }
  try { await connection?.close(); } catch { /* ignore */ }
  connection = null; pubChannel = null;
}
