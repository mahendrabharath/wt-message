// Indexer worker — consumes message.created and writes the searchable copy to
// Elasticsearch. This is the work that used to run INLINE on the send path; now
// it's off the request thread, so a slow/over-loaded ES never slows a send.
//
// Idempotent: the ES doc id is `chatId:messageId`, so re-delivering the same
// event just overwrites the same doc. Scale: run N copies — RabbitMQ load-
// balances the queue across them (competing consumers).
import { connectElasticsearch, indexMessageStrict, deleteFromIndex } from '../db/elasticsearch.js';
import { consume, connectAmqp, closeAmqp } from '../events/amqp.js';
import { QUEUES } from '../events/topology.js';
import { logger } from '../lib/logger.js';

async function handle(event) {
  const m = event.message;
  if (!m) return;

  // Delete-for-everyone → drop it from search.
  if (event.type === 'message.deleted') {
    await deleteFromIndex(m.chatId, m.id);
    logger.debug({ messageId: m.id }, 'de-indexed (deleted)');
    return;
  }

  // create / update → (re)index. Same deterministic doc id → idempotent overwrite.
  if (event.type === 'message.created' || event.type === 'message.updated') {
    if (m.type === 'system') return; // system notices aren't searchable content
    // NOTE: senderId is intentionally NOT indexed — it's the user's email (PII),
    // and search only needs body + chatId. Keeps PII out of the search store.
    await indexMessageStrict({
      chatId: m.chatId, messageId: m.id,
      type: m.type, body: m.body, createdAt: m.createdAt,
    });
    logger.debug({ messageId: m.id, op: event.type }, 'indexed');
  }
}

async function main() {
  await connectElasticsearch();
  await connectAmqp();
  await consume(QUEUES.indexer.name, handle, { prefetch: 50 });
  logger.info('indexer worker ready');
}

const shutdown = async () => { await closeAmqp(); process.exit(0); };
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

main().catch((e) => { logger.error({ err: e.message }, 'indexer failed to start'); process.exit(1); });
