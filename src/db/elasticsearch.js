import { Client } from '@elastic/elasticsearch';
import { config } from '../config/index.js';
import { logger } from '../lib/logger.js';

export const es = new Client({ node: config.elasticsearch.node });
export const ES_INDEX = config.elasticsearch.index;

let ready = false;
export const isEsReady = () => ready;

const MAPPING = {
  mappings: {
    properties: {
      chatId: { type: 'keyword' },
      messageId: { type: 'keyword' },
      // senderId is deliberately omitted — it's the user's email (PII). Search
      // matches on body and filters by chatId; identity is resolved from Scylla.
      type: { type: 'keyword' },
      body: { type: 'text' },
      createdAt: { type: 'date' },
    },
  },
};

/** Create the messages index if missing. Search is a derived read-model — the
 *  source of truth is Cassandra; ES just indexes message text for search. */
export async function connectElasticsearch() {
  try {
    const exists = await es.indices.exists({ index: ES_INDEX });
    if (!exists) {
      await es.indices.create({ index: ES_INDEX, ...MAPPING });
      logger.info({ index: ES_INDEX }, 'Elasticsearch index created');
    }
    ready = true;
    logger.info('Elasticsearch connected');
  } catch (e) {
    logger.error({ err: e.message }, 'Elasticsearch init failed (search will be degraded)');
  }
}

/** Best-effort index of one message (never block the send path on search). */
export async function indexMessage(doc) {
  try {
    await indexMessageStrict(doc);
  } catch (e) {
    logger.warn({ err: e.message }, 'indexMessage failed');
  }
}

/** Strict index (throws on failure). Used by the indexer worker so a failed
 *  index nacks → DLQ/retry instead of being silently dropped. The doc id is
 *  deterministic (`chatId:messageId`) → re-indexing is idempotent. */
export async function indexMessageStrict(doc) {
  await es.index({ index: ES_INDEX, id: `${doc.chatId}:${doc.messageId}`, document: doc });
}

/** Remove a message from the search index (on delete-for-everyone). Idempotent:
 *  a missing doc is treated as success so redelivery never fails. */
export async function deleteFromIndex(chatId, messageId) {
  try {
    await es.delete({ index: ES_INDEX, id: `${chatId}:${messageId}` });
  } catch (e) {
    if (e?.meta?.statusCode !== 404) throw e; // 404 = already gone, fine
  }
}
