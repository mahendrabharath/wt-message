# wt-message

Domain-agnostic messaging service. It owns the **HOW** of messaging — transport,
storage, ordering, delivery, status, search — and never the **WHO / WHEN / WHY**
(authorization, lifecycle), which belong to the domain services (buddy, groups,
community) and reach it via API calls + events.

**One primitive for everything:** a **Conversation** that holds ordered
**Messages**. A 1:1 DM, a group chat, and an event/community comment thread are
all the same thing — they differ only in how many participants and whether
membership is *closed* (fixed people) or *open* (domain-scoped).

| Kind | Participants | Access | Example |
|------|--------------|--------|---------|
| `direct` | 2, fixed | closed | buddy DM |
| `group` | N, fixed | closed | group chat |
| `discussion` | not stored | open (domain-authorized) | event / community comments |

**Stack:** Node + Express + Socket.IO · **ScyllaDB** (CQL, Cassandra-compatible)
for storage · **Elasticsearch** for search · **Redis** (cross-instance sockets) ·
**RabbitMQ** (durable event backbone + transactional outbox). See *Scaling architecture*.

---

## Design rules (non-negotiable)
1. Messaging owns HOW; domains own WHO/WHEN/WHY.
2. **No other service touches this service's database** — only via API/events.
3. **Never lose a message** — time-ordered ids + idempotent sends + reconnect resync.
4. **Authenticate the socket itself** (the gateway doesn't) and **authorize every join**.

---

## How the data is modelled (read this first)

Cassandra/Scylla is **not** like SQL or Mongo. You do **not** store data once and
query it flexibly. Instead you follow three rules:

1. **One table per query.** You decide *what reads you need*, then build a table
   whose key *exactly matches* that read. The same data is **duplicated** across
   several tables (storage is cheap; reads must be instant). There are **no joins**
   and **no ad-hoc `WHERE`**.
2. **The PRIMARY KEY has two parts:**
   - **Partition key** — *which drawer the row lives in*. All rows with the same
     partition key are stored **together** and fetched as one fast read.
   - **Clustering key** — *the order rows are filed inside that drawer* (and you can
     grab a sorted slice/range).
3. **You can only look something up by its drawer label (partition key).** Need to
   find it a different way? Build *another* table organised that way.

> **Filing-cabinet analogy.** A table = a cabinet. The **partition key** picks the
> **drawer**; everything in a drawer sits together. The **clustering key** is the
> **order folders are filed** in that drawer. You can yank a whole drawer instantly,
> or read a slice in order — but you *cannot* "find all red folders across every
> drawer." If you need that view, you make a second cabinet filed by colour. That's
> why we have lookup tables like `direct_index` and `conversations_by_user` — same
> data, filed a different way for a different question.

---

## Schema (implemented)

Each table below lists the **use case** (the question it answers), the **CQL**, and
**why the key is shaped that way.**

### `conversations` — "load the metadata for chat X"
```sql
CREATE TABLE conversations (
  chat_id uuid PRIMARY KEY,
  type text, status text, direct_key text,
  context_domain text, context_ref_id text,        -- e.g. buddy / matchId
  created_by text, created_at timestamp, updated_at timestamp,
  last_message_at timestamp, last_message_preview text, last_message_sender text
);
```
**Key:** partition = `chat_id` → each chat is its own drawer, looked up by id.
**Use:** open a chat → read its type/status/last-message preview.

### `direct_index` — "does a 1:1 chat between A and B already exist?"
```sql
CREATE TABLE direct_index ( direct_key text PRIMARY KEY, chat_id uuid );
```
You can't ask `conversations` "find the chat with exactly these two people" — that's
not its drawer label. So this second cabinet is filed by a **sorted `"A:B"` key**.
**Use:** when A taps B, find-or-create their DM **without creating duplicates**
(a lightweight transaction guards against two being made at once).

### `participants` — "who's in chat X, and what has each person read?"
```sql
CREATE TABLE participants (
  chat_id uuid, user_id text, role text, joined_at timestamp,
  last_read_id timeuuid, last_delivered_id timeuuid,
  PRIMARY KEY ((chat_id), user_id)
);
```
**Key:** partition = `chat_id` (all members of a chat in one drawer), clustering =
`user_id` (filed by member).
**Two uses:** (1) **authorization** — "is user U a member of chat X?" is a single
point read; (2) **read receipts** — each member's `last_read_id` cursor (✓✓).

### `conversations_by_user` — "list MY chats (the inbox)"
```sql
CREATE TABLE conversations_by_user (
  user_id text, chat_id uuid, last_message_at timestamp,
  PRIMARY KEY ((user_id), chat_id)
);
```
`conversations` is filed by `chat_id`, so it can't answer "all of *my* chats."
This cabinet is filed by `user_id` (your drawer holds all your chats). Same chat
appears once per participant here — that's normal denormalisation.
**Use:** the conversation-list screen.

### `messages` — "give me this chat's messages (latest / a page / since a point)"
```sql
CREATE TABLE messages (
  chat_id uuid, message_id timeuuid, client_msg_id text, sender_id text,
  type text, body text, media_meta text, reply_to timeuuid,
  edited_at timestamp, deleted_for_everyone boolean, created_at timestamp,
  PRIMARY KEY ((chat_id), message_id)
) WITH CLUSTERING ORDER BY (message_id DESC);
```
**The heart of the service.** Partition = `chat_id` (all of one chat's messages in
one drawer), clustering = `message_id` (a **time-ordered `timeuuid`**) sorted
**newest-first**.
**Three uses from one table:**
- **Latest N:** `WHERE chat_id=? LIMIT 30`
- **Scroll back (history):** `WHERE chat_id=? AND message_id < ? LIMIT 30`
- **Reconnect resync (never-lose):** `WHERE chat_id=? AND message_id > ? ORDER BY message_id ASC` → everything you missed while disconnected.

`timeuuid` replaces a per-chat counter (Cassandra has no atomic auto-increment); the
id itself encodes time, so it both **identifies** and **orders** the message.

### `messages_by_client` — "have I already saved this exact send?" (idempotency)
```sql
CREATE TABLE messages_by_client (
  chat_id uuid, client_msg_id text, message_id timeuuid,
  PRIMARY KEY ((chat_id, client_msg_id))
);
```
The client attaches a unique `client_msg_id` to each send. We `INSERT ... IF NOT
EXISTS` here first; if it's already there, the send is a **retry** and we return the
*existing* message instead of creating a duplicate.
**Use:** flaky network / offline retries never double-post.

### `chat_requests` + `chat_requests_by_recipient` — the "request to chat" handshake
```sql
CREATE TABLE chat_requests (
  from_user text, to_user text, status text, message text,
  context_domain text, context_ref_id text, created_at timestamp, updated_at timestamp,
  PRIMARY KEY ((from_user, to_user))
);
CREATE TABLE chat_requests_by_recipient (
  to_user text, created_at timestamp, from_user text, status text,
  PRIMARY KEY ((to_user), created_at, from_user)
) WITH CLUSTERING ORDER BY (created_at DESC);
```
First cabinet answers "the request between A and B" (filed by the pair). Second
answers "**list the requests sent TO me**, newest first" (filed by recipient, ordered
by time). Two questions → two cabinets.

### Elasticsearch index `messages` (search, not source of truth)
On each send we also index `{ chatId, messageId, senderId, type, body, createdAt }`.
Cassandra stays the source of truth; ES just powers **text search** within a chat.

---

## Groups & discussions tables (implemented)
Same primitive — these add group + comment-thread support. (`conversations` also
gained `title` and `access` columns; `messages` gained `root_id`.)

### `conversation_by_context` — "find the discussion thread for event E"
```sql
CREATE TABLE conversation_by_context (
  context_domain text, context_ref_id text, chat_id uuid,
  PRIMARY KEY ((context_domain, context_ref_id))
);
```
**Key:** partition = `(domain, refId)`. **Use:** open an event/community → one point
lookup gives its discussion thread (created on first use, deduped via LWT).
Discussions are `type='discussion'`, `access='open'` — **no participant rows**
(membership/authorization is the domain's job).

### `replies_by_root` — "give me the replies under comment C" (threading)
```sql
CREATE TABLE replies_by_root (
  chat_id uuid, root_id timeuuid, message_id timeuuid,
  PRIMARY KEY ((chat_id, root_id), message_id)
) WITH CLUSTERING ORDER BY (message_id ASC);
```
**Key:** partition = `(chat_id, root_id)` (one drawer per thread), clustering =
`message_id` ASC (oldest first). A top-level message is its own root; a reply
inherits its parent's `root_id`, so a whole thread shares one root.

### `reactions` — "who reacted to message M, with what"
```sql
CREATE TABLE reactions (
  chat_id uuid, message_id timeuuid, user_id text, emoji text,
  PRIMARY KEY ((chat_id, message_id), user_id)
);
```
**Key:** partition = `(chat_id, message_id)` (all reactions to a message together),
clustering = `user_id`. **One row per user per message** → re-reacting just
overwrites; toggling is a delete. Works for DMs, groups, and discussions.

### `outbox` — "events waiting to be published" (transactional outbox)
```sql
CREATE TABLE outbox (
  shard int, event_id timeuuid, type text, payload text,
  PRIMARY KEY ((shard), event_id)
) WITH CLUSTERING ORDER BY (event_id ASC);
```
**Key:** partition = `shard` (spreads writes; events for one chat share a shard,
so they publish in order), clustering = `event_id` ASC (FIFO). The message row
and its event are written in **one logged batch** (atomic) — so a committed
message *always* has an event here. The relay publishes pending rows to RabbitMQ
and **deletes** them, so the table only ever holds not-yet-published events (stays
tiny). This is what guarantees zero message loss even if the broker is down.

---

## Routes

> **Public API is namespaced under `/api/wt-message`** (the gateway maps
> `/api/wt-message → wt-message`, avoiding any clash with the legacy `/api/chats` on
> wtb). `/internal/*` is service-to-service only (not exposed through the gateway).

### REST — client (requires user JWT: `Authorization: Bearer <token>`)
| Method | Path | Purpose |
|--------|------|---------|
| GET  | `/api/wt-message/health` | liveness + Scylla/ES status |
| GET  | `/api/wt-message/chats` | my conversations (inbox) |
| POST | `/api/wt-message/chats/direct` | create/get a 1:1 chat `{ targetUserId, context? }` |
| GET  | `/api/wt-message/chats/:id/messages?before=&since=&limit=` | history (`before`) or **resync** (`since`) |
| POST | `/api/wt-message/chats/:id/messages` | **send** `{ clientMsgId, body, type?, mediaMeta?, replyTo? }` → `{ message, duplicate }` (reply carries a denormalized `replyPreview`) |
| PATCH | `/api/wt-message/chats/:id/messages/:mid` | **edit** text `{ body }` (sender-only) → `{ message }` |
| DELETE | `/api/wt-message/chats/:id/messages/:mid` | **delete for everyone** (sender-only) → tombstoned `{ message }` |
| POST | `/api/wt-message/chats/:id/read` | read receipt `{ upToId }` |
| POST | `/api/wt-message/chats/:id/delivered` | delivered receipt `{ upToId }` |
| GET  | `/api/wt-message/chats/:id/messages/search?q=` | search within a chat |
| POST | `/api/wt-message/chats/:id/block` | block the conversation |
| POST | `/api/wt-message/chats/group` | create a group `{ title, participants[] }` (creator = admin) |
| POST · DELETE | `/api/wt-message/chats/:id/participants[/:userId]` | add / remove a group member (posts a system message) |
| POST · DELETE · GET | `/api/wt-message/chats/:id/messages/:mid/reactions` | add / remove / list reactions |

> `GET /api/wt-message/chats` (inbox) returns each conversation with an `unreadCount`.
> **Attachments:** the bytes live in the uploads service; a message just carries
> `type` (`image`/`video`/`file`/…) + a `mediaMeta` reference `{ url, mime, size, … }`.

### REST — discussions (event/community comments; user JWT, **open access**)
| Method | Path | Purpose |
|--------|------|---------|
| GET  | `/api/wt-message/discussions/:id/messages?before=&since=` | comments (history / resync) |
| POST | `/api/wt-message/discussions/:id/messages` | post a comment `{ clientMsgId, body, replyTo? }` |
| GET  | `/api/wt-message/discussions/:id/threads/:rootId` | replies under a comment |
| POST · DELETE · GET | `/api/wt-message/discussions/:id/messages/:mid/reactions` | reactions |

### REST — internal (service-to-service, header `x-internal-secret`)
| Method | Path | Purpose |
|--------|------|---------|
| POST | `/internal/chats` | domain creates a chat `{ userA, userB, context }` |
| POST | `/internal/chats/:id/block` | domain blocks a chat (e.g. unfriend) |
| POST | `/internal/discussions` | get/create an entity's discussion thread `{ context: { domain, refId } }` |
| POST | `/internal/requests` | create a chat request `{ from, to, message?, context? }` |
| GET  | `/internal/requests/:userId` | list requests to a user |
| POST | `/internal/requests/:from/:to/status` | accept/reject `{ status }` |

### Socket.IO (JWT in `handshake.auth.token`)
> Path is configurable via `SOCKET_PATH` (default `/socket.io`). Behind the gateway
> it is mounted as `/messaging-socket` to avoid clashing with wtb's `/socket.io`.

| Direction | Event | Notes |
|-----------|-------|-------|
| client → | `joinChat(chatId)` | participant-gated |
| client → | `leaveChat(chatId)` · `typingStart/Stop(chatId)` | |
| client → | `markRead { chatId, upToId }` · `markDelivered { chatId, upToId }` | receipts |
| → client | `message.new { message }` | new message in a joined room |
| → client | `message.update { message }` | message edited |
| → client | `message.delete { message }` | message deleted-for-everyone (tombstoned) |
| → client | `reaction.update { chatId, messageId, userId, emoji?, op }` | reaction add/remove |
| → client | `status.update { chatId, userId, status, upToId }` | `status` = read \| delivered |
| → client | `typing { chatId, userId, isTyping }` | |

---

## Reliability model (never lose a message)
1. **Idempotent send** — `clientMsgId` + `messages_by_client` (LWT) → retries never duplicate.
2. **Time-ordered ids** — `timeuuid` gives stable identity + ordering without an atomic counter.
3. **Resync on reconnect** — client tracks the last id it has; on (re)connect it calls `?since=<lastId>` and gets the gap. Nothing is lost across drops.
4. **Transactional outbox** — the message and its `message.created` event commit in one atomic batch; a relay publishes to RabbitMQ and only then deletes. A broker outage parks events in the outbox; they replay on recovery (verified by `test/phaseB-resilience.mjs`).

---

## Scaling architecture (implemented)

There are **two fan-out paths**, deliberately separate:

| | **Redis adapter** | **RabbitMQ backbone** |
|---|---|---|
| Job | live delivery to **connected sockets**, across all instances | guarantee **side-effects** (search index, push, other services) |
| Nature | ephemeral, fire-and-forget, ms latency | durable, retried, survives crashes |
| If down | live updates pause; history intact in Scylla | events park in the outbox → replay; nothing lost |

```
                       ┌──────── nginx LB (ip_hash, ws upgrade) ────────┐
   clients  ─────────▶ │   instance A (:6010)    instance B (:6011) ... │
                       └──────┬───────────────────────┬─────────────────┘
        live emits ◀── Redis ─┘   (Socket.IO adapter)  │
                                                        ▼ write msg + event (1 atomic batch)
                                                  ┌───────────┐
                                                  │  ScyllaDB │  outbox table
                                                  └─────┬─────┘
                                          relay polls   │  publish (confirms) + delete
                                                        ▼
                                                  ┌───────────┐  topic exchange + DLQ
                                                  │ RabbitMQ  │
                                                  └──┬─────┬──┘
                                          wt.indexer │     │ wt.notifier
                                                     ▼     ▼
                                              Elasticsearch   push fan-out (idempotent)
```

- **Redis** — Socket.IO adapter so an emit on one instance reaches sockets on every
  instance. Disabled automatically if `REDIS_URL` is unset (single-instance mode).
  *Proof: `test/phaseA-crossinstance.mjs`.*
- **RabbitMQ** — one topic exchange (`wt.messaging`); workers bind queues per routing
  key, each with a **dead-letter queue** for poison messages. Disabled if
  `RABBITMQ_URL` is unset (side-effects fall back to inline). *Proof:
  `test/phaseBC-pipeline.mjs`.*
- **Outbox relay** (`worker:relay`) — single process; reads pending events FIFO per
  shard, publishes with **publisher confirms**, deletes on confirm.
- **Workers** — `indexer` (→ ES, idempotent by `chatId:messageId`) and `notifier`
  (recipient fan-out, idempotent via a Redis `seen` guard). Run N of each; RabbitMQ
  load-balances the queue across them.

---

## Run (local)

**Single instance (dev):**
```bash
cd wt-message
docker compose up -d         # Scylla(:9042) ES(:9200) Redis(:6379) RabbitMQ(:5672, UI :15672)
npm install
npm run dev                  # API + sockets on :6010
curl localhost:6010/api/wt-message/health
```

**Workers (durable pipeline) — separate processes:**
```bash
npm run worker:relay         # outbox → RabbitMQ
npm run worker:indexer       # message.created → Elasticsearch
npm run worker:notifier      # message.created → push fan-out
```

**Multi-instance behind nginx (scale-out proof):**
```bash
infra/run-cluster.sh         # 2 instances + nginx LB on :6009 (needs docker compose up first)
```

**Tests:** `node test/standalone-suite.mjs` (46 checks — full feature + edge-case
sweep) · `node test/phaseA-crossinstance.mjs` · `node test/phaseBC-pipeline.mjs` ·
`node test/phaseB-resilience.mjs`

**Drive it by hand (`test/wtm.mjs`)** — a tiny CLI that mints the JWT for you:
```bash
node test/wtm.mjs chat alice bob                 # create/get a 1:1 chat → chatId
node test/wtm.mjs send alice <chatId> "hi bob"   # send a message
node test/wtm.mjs list bob                        # bob's inbox (with unread counts)
node test/wtm.mjs history alice <chatId>          # messages in a chat
node test/wtm.mjs request alice bob "connect?"    # create a chat REQUEST (internal handshake)
node test/wtm.mjs requests bob                     # list requests TO bob
node test/wtm.mjs accept alice bob                 # accept the request
```

**Data-store UIs** (all started by `docker compose up -d`):

| Store | UI | URL | Connect with |
|-------|----|-----|--------------|
| RabbitMQ | built-in management | http://localhost:15672 | user `wtmsg` / pass `wtmsg` |
| Elasticsearch | elasticvue | http://localhost:8080 | Add cluster → `http://localhost:9200` (no auth) |
| Redis | RedisInsight | http://localhost:5540 | Add DB → host `host.docker.internal`, port `6379` |
| ScyllaDB | AxonOps Workbench (desktop) | [download](https://axonops.com/workbench/) | connect `127.0.0.1:9042`, no auth, DC `datacenter1` → keyspace `wt_message`. Browse tables via the **CQL Console** (`SELECT * FROM wt_message.messages LIMIT 50;`). CLI alt: `docker exec -it wtmsg-scylla cqlsh` |

### Inspecting the data WITHOUT a UI (CLI)

Every store ships its own CLI inside its container — `docker exec` into it. No GUI needed.
General shape: `docker exec [-it] <container> <store-cli> <command>` (`-it` = interactive shell).

**ScyllaDB — `cqlsh` (the source of truth).** SQL-like.
```bash
docker exec -it wtmsg-scylla cqlsh                                   # interactive shell
docker exec wtmsg-scylla cqlsh -e "DESCRIBE KEYSPACE wt_message;"    # list tables/schema
docker exec wtmsg-scylla cqlsh -e "SELECT * FROM wt_message.messages LIMIT 10;"
docker exec wtmsg-scylla cqlsh -e "SELECT COUNT(*) FROM wt_message.outbox;"   # pending events
# messages in one chat, newest first:
docker exec wtmsg-scylla cqlsh -e "SELECT sender_id,type,body FROM wt_message.messages WHERE chat_id=<uuid>;"
```

**Elasticsearch — plain HTTP with `curl` (the search copy).** It *is* a REST API.
```bash
curl localhost:9200/_cat/indices?v                 # list indices
curl localhost:9200/messages/_count                # how many docs
curl 'localhost:9200/messages/_search?pretty'      # browse all
curl 'localhost:9200/messages/_search?q=body:hello&pretty'   # text search
curl localhost:9200/messages/_mapping?pretty       # the field schema
```

**Redis — `redis-cli` (transient: socket adapter + dedup keys).**
```bash
docker exec wtmsg-redis redis-cli KEYS '*'                 # all keys (dev only — don't on prod)
docker exec wtmsg-redis redis-cli KEYS 'notif:seen:*'      # notifier dedup guards
docker exec wtmsg-redis redis-cli PUBSUB CHANNELS '*'      # Socket.IO adapter channels
docker exec wtmsg-redis redis-cli MONITOR                  # LIVE stream of every command (Ctrl-C)
docker exec wtmsg-redis redis-cli GET <key>                # one value · TTL <key> for expiry
```

**RabbitMQ — `rabbitmqctl` / management HTTP API (events in flight).**
```bash
docker exec wtmsg-rabbit rabbitmqctl list_queues name messages   # queue depth (usually ~0: consumed fast)
docker exec wtmsg-rabbit rabbitmqctl list_exchanges
docker exec wtmsg-rabbit rabbitmqctl list_bindings
curl -s -u wtmsg:wtmsg localhost:15672/api/queues | jq '.[].name'   # same via HTTP API
# peek messages without consuming (requeue):
curl -s -u wtmsg:wtmsg -XPOST localhost:15672/api/queues/%2F/wt.indexer/get \
  -H 'content-type: application/json' -d '{"count":5,"ackmode":"ack_requeue_true","encoding":"auto"}'
```

> **What you'll actually find where:** Scylla holds everything permanently (messages,
> conversations, the self-draining `outbox`). ES mirrors message *text* for search.
> Redis/RabbitMQ are mostly **empty at rest** — Redis keys are short-lived and RabbitMQ
> queues sit near 0 because workers consume within milliseconds. Seeing them empty is
> healthy, not broken; to catch events mid-flight, stop a worker first (as in
> `test/phaseB-resilience.mjs`) then look.

## Roadmap
- **P0 Scaffold** ✅ — boots, `/health`, socket JWT auth + participant-gated joins.
- **P1 Reliability** ✅ — idempotent send, time-ordered ids, history, since-resync, read receipts, chat requests.
- **Storage = Scylla, Search = ES** ✅
- **Group chats** ✅ — create + add/remove members + roles + system messages.
- **Discussions/comments** ✅ — open access, per-entity threads, reply threading, reactions.
- **P2 Redis** ✅ — socket adapter + nginx LB + multi-instance (sticky sessions).
- **P3 Broker** ✅ — RabbitMQ + transactional outbox + relay + indexer/notifier workers + DLQ.
- **Observability** ✅ — health reports Redis/events/outbox backlog; reconnect/backoff; graceful drain.
- **Next:** UI integration; client offline outbox; presence; metrics endpoint.

## Layout
```
src/
  config/      env (incl. redis, rabbitmq, outbox, notifications)
  db/          cassandra (Scylla) connection + schema · elasticsearch client/index
  lib/         logger · ids (timeuuid helpers)
  repos/       conversationRepo · messageRepo · chatRequestRepo · outboxRepo  (CQL)
  services/    messagingService (orchestration: send/fetch/resync/read/search/block)
  auth/        jwt verify · REST guard (user + internal) · participant authz
  realtime/    socket.io (JWT auth + participant-gated rooms) · redisAdapter (cross-instance)
  events/      topology (exchange/queues/DLQ) · amqp (connect/publish/consume + reconnect)
  workers/     outboxRelay · indexer · notifier   (separate processes)
  routes/      health · chats (client) · discussions · internal (service-to-service)
  app.js       express app
  server.js    http + socket + redis adapter + cassandra + es + listen
infra/         nginx/nginx.conf · run-cluster.sh
test/          phaseA-crossinstance · phaseBC-pipeline · phaseB-resilience
```
