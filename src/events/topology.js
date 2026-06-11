import { config } from '../config/index.js';

// The event contract for wt-message. Everything publishes to ONE topic exchange;
// consumers bind a queue with a routing-key pattern to get the subset they care
// about. This is the decoupling boundary: producers never name consumers.
//
//   producers ──▶ [ wt.messaging (topic) ] ──┬─ key "message.created" ─▶ wt.indexer  ─▶ ES
//                                             └─ key "message.created" ─▶ wt.notifier ─▶ push
//
// Each work queue has a dead-letter exchange (DLX). If a consumer nacks a message
// (e.g. a poison payload it can never process), RabbitMQ routes it to the DLX →
// a .dlq queue, instead of redelivering forever. You inspect/replay the DLQ.

export const EXCHANGE = config.rabbitmq.exchange;       // 'wt.messaging' (topic)
export const DLX = `${EXCHANGE}.dlx`;                    // dead-letter exchange

// Routing keys = event types.
export const RK = {
  MESSAGE_CREATED: 'message.created',
  MESSAGE_UPDATED: 'message.updated',
  MESSAGE_DELETED: 'message.deleted',
  MESSAGE_READ: 'message.read',
};

// Work queues. Each binds one or more routing keys and dead-letters to the DLX.
//   indexer keeps the search index in sync → cares about create/update/delete.
//   notifier only pushes on NEW messages.
export const QUEUES = {
  indexer: { name: 'wt.indexer', bind: [RK.MESSAGE_CREATED, RK.MESSAGE_UPDATED, RK.MESSAGE_DELETED] },
  notifier: { name: 'wt.notifier', bind: [RK.MESSAGE_CREATED] },
};

/**
 * Idempotently declare the whole topology on a channel. Safe to call from every
 * producer and consumer at startup (asserts are no-ops if already present).
 */
export async function assertTopology(ch) {
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
  await ch.assertExchange(DLX, 'topic', { durable: true });

  for (const q of Object.values(QUEUES)) {
    const dlq = `${q.name}.dlq`;
    // Main queue dead-letters to the DLX under the queue's own name as routing key.
    await ch.assertQueue(q.name, {
      durable: true,
      deadLetterExchange: DLX,
      deadLetterRoutingKey: q.name,
    });
    await ch.assertQueue(dlq, { durable: true });
    await ch.bindQueue(dlq, DLX, q.name);
    for (const rk of q.bind) await ch.bindQueue(q.name, EXCHANGE, rk);
  }
}
