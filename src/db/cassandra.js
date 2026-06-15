import { Client } from 'cassandra-driver';
import { config } from '../config/index.js';
import { logger } from '../lib/logger.js';

const { contactPoints, localDataCenter, keyspace } = config.cassandra;

let client = null;
let ready = false;
export const isCassandraReady = () => ready;
export const cql = () => client;

const KEYSPACE_DDL = `
CREATE KEYSPACE IF NOT EXISTS ${keyspace}
WITH replication = {'class':'SimpleStrategy','replication_factor':1}`;

// Query-first schema. Each table serves a specific access pattern.
const TABLES = [
  // Conversation metadata (by id). type = direct | group | discussion
  `CREATE TABLE IF NOT EXISTS conversations (
     chat_id uuid PRIMARY KEY,
     type text, status text, direct_key text, title text,
     context_domain text, context_ref_id text,
     created_by text, created_at timestamp, updated_at timestamp,
     last_message_at timestamp, last_message_preview text, last_message_sender text
   )`,
  // 1:1 dedup: sorted "a:b" -> chat_id
  `CREATE TABLE IF NOT EXISTS direct_index (
     direct_key text PRIMARY KEY, chat_id uuid
   )`,
  // Membership + per-participant read/delivery cursors
  `CREATE TABLE IF NOT EXISTS participants (
     chat_id uuid, user_id text, role text, joined_at timestamp,
     last_read_id timeuuid, last_delivered_id timeuuid,
     PRIMARY KEY ((chat_id), user_id)
   )`,
  // "My chats" list
  `CREATE TABLE IF NOT EXISTS conversations_by_user (
     user_id text, chat_id uuid, last_message_at timestamp,
     PRIMARY KEY ((user_id), chat_id)
   )`,
  // Messages, newest-first within a chat (timeuuid clustering)
  `CREATE TABLE IF NOT EXISTS messages (
     chat_id uuid, message_id timeuuid, client_msg_id text, sender_id text,
     type text, body text, media_meta text, attachments text, reply_to timeuuid, root_id timeuuid,
     edited_at timestamp, deleted_for_everyone boolean, created_at timestamp,
     PRIMARY KEY ((chat_id), message_id)
   ) WITH CLUSTERING ORDER BY (message_id DESC)`,
  // Find an entity's discussion thread: (event, eventId) -> chat_id
  `CREATE TABLE IF NOT EXISTS conversation_by_context (
     context_domain text, context_ref_id text, chat_id uuid,
     PRIMARY KEY ((context_domain, context_ref_id))
   )`,
  // Comment threads: all replies under a root message, oldest-first
  `CREATE TABLE IF NOT EXISTS replies_by_root (
     chat_id uuid, root_id timeuuid, message_id timeuuid,
     PRIMARY KEY ((chat_id, root_id), message_id)
   ) WITH CLUSTERING ORDER BY (message_id ASC)`,
  // Reactions: one row per (message, user) — a user's reaction overwrites itself
  `CREATE TABLE IF NOT EXISTS reactions (
     chat_id uuid, message_id timeuuid, user_id text, emoji text,
     PRIMARY KEY ((chat_id, message_id), user_id)
   )`,
  // Idempotency: (chat, clientMsgId) -> message_id  (written via LWT)
  `CREATE TABLE IF NOT EXISTS messages_by_client (
     chat_id uuid, client_msg_id text, message_id timeuuid,
     PRIMARY KEY ((chat_id, client_msg_id))
   )`,
  // Chat requests
  `CREATE TABLE IF NOT EXISTS chat_requests (
     from_user text, to_user text, status text, message text,
     context_domain text, context_ref_id text, created_at timestamp, updated_at timestamp,
     PRIMARY KEY ((from_user, to_user))
   )`,
  `CREATE TABLE IF NOT EXISTS chat_requests_by_recipient (
     to_user text, created_at timestamp, from_user text, status text,
     PRIMARY KEY ((to_user), created_at, from_user)
   ) WITH CLUSTERING ORDER BY (created_at DESC)`,
  // Transactional OUTBOX. The message INSERT and the event row are written in
  // ONE logged batch (atomic) — so if a message is committed, its event is
  // guaranteed to be here. A relay then publishes pending rows to RabbitMQ and
  // DELETEs them, so this table only ever holds not-yet-published events (stays
  // tiny). Sharded so writes spread across partitions instead of one hotspot;
  // events for the same chat share a shard, preserving per-chat publish order.
  `CREATE TABLE IF NOT EXISTS outbox (
     shard int, event_id timeuuid, type text, payload text,
     PRIMARY KEY ((shard), event_id)
   ) WITH CLUSTERING ORDER BY (event_id ASC)`,
];

export async function connectCassandra() {
  // Step 1: bootstrap connection (no keyspace) to ensure the keyspace exists.
  const bootstrap = new Client({ contactPoints, localDataCenter });
  await bootstrap.connect();
  await bootstrap.execute(KEYSPACE_DDL);
  await bootstrap.shutdown();

  // Step 2: main keyspace-scoped client + create tables (idempotent).
  client = new Client({ contactPoints, localDataCenter, keyspace });
  await client.connect();
  for (const ddl of TABLES) await client.execute(ddl);

  // Additive column migrations for already-created tables. CQL has no
  // "ADD COLUMN IF NOT EXISTS", so we run each and ignore "already exists".
  const MIGRATIONS = [
    'ALTER TABLE conversations ADD title text',
    'ALTER TABLE conversations ADD access text',
    'ALTER TABLE messages ADD root_id timeuuid',
    // Denormalized snapshot of the quoted message so the UI renders a reply
    // bubble without a second fetch: JSON { messageId, senderId, type, snippet }.
    'ALTER TABLE messages ADD reply_preview text',
    // Album messages: JSON array of media objects [{ url, mime, size, width,
    // height, name }] so ONE message can carry a caption (body) + N images.
    // `media_meta` stays for single non-image media (audio/video/doc).
    'ALTER TABLE messages ADD attachments text',
  ];
  for (const m of MIGRATIONS) {
    try { await client.execute(m); } catch (e) {
      if (!/exist|conflict/i.test(e.message)) logger.warn({ err: e.message, m }, 'migration skipped');
    }
  }

  ready = true;
  logger.info({ keyspace }, 'Cassandra/Scylla connected + schema ensured');
  return client;
}

export async function shutdownCassandra() {
  ready = false;
  if (client) await client.shutdown();
}
