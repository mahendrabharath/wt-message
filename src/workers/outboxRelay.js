// Outbox relay — the bridge between Scylla (source of truth) and RabbitMQ.
//
//   loop: for each shard → read pending events (FIFO) → publish to RabbitMQ →
//         wait for the broker's CONFIRM → only then DELETE the outbox row.
//
// Crash safety: if we die after publishing but before deleting, the row is still
// there and we republish next loop (at-least-once). Consumers are idempotent, so
// a duplicate publish is harmless. If RabbitMQ is down, publishEvent rejects, we
// don't delete, and rows simply accumulate until it recovers — nothing is lost.
//
// SINGLETON: run exactly ONE relay process. Two relays would read the same shard
// and double-publish (still safe thanks to idempotent consumers, just wasteful).
import { connectCassandra, shutdownCassandra } from '../db/cassandra.js';
import { connectAmqp, publishEvent, closeAmqp } from '../events/amqp.js';
import * as outbox from '../repos/outboxRepo.js';
import { config } from '../config/index.js';
import { logger } from '../lib/logger.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let running = true;

async function drainShard(shard) {
  let published = 0;
  for (;;) {
    const rows = await outbox.fetchPending(shard, config.outbox.batchSize);
    if (!rows.length) break;
    for (const ev of rows) {
      await publishEvent(ev.type, ev.payload); // resolves only on broker confirm
      await outbox.remove(ev.shard, ev.eventId); // safe to delete now
      published++;
    }
    if (rows.length < config.outbox.batchSize) break; // shard drained
  }
  return published;
}

async function loop() {
  while (running) {
    let total = 0;
    for (let s = 0; s < config.outbox.shards && running; s++) {
      try { total += await drainShard(s); }
      catch (err) { logger.error({ err: err.message, shard: s }, 'relay shard failed (will retry)'); }
    }
    if (total > 0) logger.info({ published: total }, 'relay flushed');
    if (total === 0) await sleep(config.outbox.pollMs); // idle backoff
  }
}

async function main() {
  if (!config.rabbitmq.url) { logger.error('RABBITMQ_URL not set — relay has nothing to publish to'); process.exit(1); }
  await connectCassandra();
  await connectAmqp();
  logger.info({ shards: config.outbox.shards, pollMs: config.outbox.pollMs }, 'outbox relay started');
  loop();
}

const shutdown = async (sig) => {
  logger.info({ sig }, 'relay shutting down');
  running = false;
  await sleep(50);
  await closeAmqp();
  await shutdownCassandra();
  process.exit(0);
};
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

main().catch((e) => { logger.error({ err: e.message }, 'relay failed to start'); process.exit(1); });
