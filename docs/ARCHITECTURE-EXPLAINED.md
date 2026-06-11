# wt-message, explained from zero

You're a frontend dev. You know HTTP, a bit of a database, and React state. This
doc builds everything else from there — every scary word (worker, shard, relay,
AMQP, outbox…) gets a plain-English definition, an analogy, a diagram, and the
actual line of our code that does it.

Read top to bottom once. Don't memorize — just get the shape.

---

## 0. The one-sentence summary

> When you send a chat message, we **save it once** (Scylla), **show it instantly**
> to everyone online (Redis + sockets), and **guarantee the slow follow-up work**
> — search indexing, push notifications — happens even if a server crashes (outbox
> + RabbitMQ + workers).

Everything below is just *how* we keep that promise.

---

## 1. The whole picture (one diagram)

```
                                      YOUR PHONE
                                          │  POST /api/wt-message/chats/:id/messages
                                          ▼
                         ┌─────────────────────────────────┐
                         │   nginx  (LOAD BALANCER, :6009)  │   picks one instance
                         └───────────────┬─────────────────┘
                  ┌──────────────────────┼──────────────────────┐
                  ▼                       ▼                       ▼
          ┌──────────────┐       ┌──────────────┐        ┌──────────────┐
          │  instance A  │       │  instance B  │  ...    │  instance C  │   ← "INSTANCES"
          │  (node, 6010)│       │  (node, 6011)│         │              │     (copies of
          └──────┬───────┘       └──────────────┘         └──────────────┘      the API)
                 │   ▲                                                         
   (1) save      │   │  (2) "new message!" to everyone online, on ANY instance 
   message       │   └──────────────── REDIS ◀──────────────────────────────  ← live, fast
                 ▼
          ┌──────────────┐
          │   ScyllaDB   │   the database = SOURCE OF TRUTH
          │  ┌────────┐  │
          │  │ outbox │  │   ← a to-do list of "events I still need to announce"
          │  └───┬────┘  │
          └──────┼───────┘
                 │  (3) RELAY reads the to-do list and announces each event
                 ▼
          ┌──────────────┐
          │   RabbitMQ   │   the POST OFFICE for events (durable, reliable)
          └───┬──────┬───┘
              │      │   (4) two departments subscribe:
       ┌──────┘      └───────┐
       ▼                     ▼
  ┌─────────┐          ┌──────────┐
  │ indexer │          │ notifier │   ← "WORKERS" (separate programs)
  │ worker  │          │  worker  │
  └────┬────┘          └────┬─────┘
       ▼                    ▼
 Elasticsearch        push notifications
 (search index)       to other people
```

Keep this picture in your head. The rest of the doc zooms into each number.

---

## 2. Glossary — every term, in plain English

### Instance
**One running copy of our server program.** `node src/server.js` = one instance.
At scale you run several identical copies so you can handle more users — like
opening more checkout lanes at a supermarket. Each is called an *instance*.

> Frontend analogy: it's like running your Node API on 3 machines instead of 1.

### Load balancer (nginx)
**The traffic cop in front of the instances.** A request arrives; the load
balancer picks which instance handles it. We use **nginx**. Our config:
`infra/nginx/nginx.conf`.

```
upstream wt_message {
  ip_hash;                            # same client → same instance (see below)
  server host.docker.internal:6010;   # instance A
  server host.docker.internal:6011;   # instance B
}
```

`ip_hash` = **sticky sessions**: the same phone keeps hitting the same instance.
Needed because a websocket starts as a normal HTTP request that then "upgrades" —
both halves must land on the same instance.

### Source of truth
**The one place that holds the real, permanent data.** For us that's **ScyllaDB**.
Everything else (the search index, what's on screen) is a *copy* derived from it.
If a copy is lost, we can rebuild it from the source of truth. If the source of
truth is lost, it's gone — so it gets the most care.

### Scylla / Cassandra
A database, like SQL but built to spread across many machines and never have a
single point of failure. The trade-off: **no JOINs, no cross-table transactions,
no auto-increment id.** You design one table per question you ask (see the schema
in the main README). This is why we need tricks like the outbox.

### Redis (the adapter)
**A shared scratchpad/megaphone all instances can read and write instantly.**
We use it so that when instance A wants to shout "new message!", instances B and C
hear it too and can push it to *their* connected phones.

```
Without Redis:  A shouts → only phones on A hear it.   ❌ B's users miss it.
With Redis:     A shouts → Redis → A, B, C all shout to their phones.  ✅
```

Code: `src/realtime/redisAdapter.js`. It's literally two lines of wiring:
```js
const adapter = buildRedisAdapter();   // connect to Redis
if (adapter) io.adapter(adapter);      // tell Socket.IO to use it
```

### Event
**A small note that says "something happened."** e.g.
`{ type: 'message.created', chatId, message }`. Events are how one part of the
system tells other parts "a thing occurred — react if you care." The sender
doesn't know or care who listens. That's the whole point: **decoupling.**

### Outbox
**A to-do list, stored in the database, of events we still need to announce.**

Why does it exist? Because of a nasty timing problem. When you send a message we
must do two things: (a) save the message, (b) announce the `message.created` event.
If we save the message, then the server crashes *before* announcing — the event is
lost forever. Search never indexes it, nobody gets notified.

The fix: save the message **and** drop the event into an `outbox` table **in the
same atomic write**. Atomic = both happen or neither happens. Now a saved message
*always* has its event waiting safely in the outbox. Announcing it can happen a
moment later, and if we crash, the event is still sitting there.

```
        ┌─────────── ONE ATOMIC WRITE (logged batch) ───────────┐
send →  │  INSERT message                                        │
        │  INSERT outbox row {type:'message.created', payload}   │
        └───────────────────────────────────────────────────────┘
                                  │
                later…  relay picks up the outbox row and announces it
```

Code: the atomic write is in `src/repos/messageRepo.js` (`sendIdempotent`); the
outbox row is built in `src/repos/outboxRepo.js`.

> Real-world analogy: your **outbox tray** at a desk. You finish a letter and drop
> it in the tray (instant, can't fail). The mail carrier picks it up later. If you
> faint right after dropping it, the letter is still in the tray — it'll go out.

### Relay
**A small program whose only job is: read the outbox → hand each event to RabbitMQ
→ delete it from the outbox.** "Relay" because it relays events from the database
to the message broker.

```
loop forever:
   rows = read pending events from outbox
   for each row:
       publish to RabbitMQ   ← wait for RabbitMQ to CONFIRM it saved the event
       delete row from outbox ← only after the confirm, so we never lose it
   if nothing to do: sleep a moment
```

Code: `src/workers/outboxRelay.js`. The "wait for confirm, then delete" is the key
safety bit — if RabbitMQ is down, publish fails, we DON'T delete, and we retry next
loop. Nothing is lost.

> Mail analogy: the **mail carrier**. Picks letters from your outbox tray, drops
> them at the post office, and only checks them off once the post office accepts them.

### AMQP / RabbitMQ
**RabbitMQ** is a "message broker" — think **post office for events**. Programs drop
events in; other programs pick them up. It's durable (events survive restarts) and
reliable (it retries, confirms, and dead-letters failures).

**AMQP** is just the *language/protocol* programs use to talk to RabbitMQ —
"Advanced Message Queuing Protocol." Like HTTP is the language browsers use to talk
to web servers, AMQP is the language our code uses to talk to RabbitMQ. The npm
library `amqplib` speaks it. Our wrapper: `src/events/amqp.js`.

Inside RabbitMQ, three words:
- **Exchange** = the sorting counter. Everything is published *to* the exchange.
  Ours is a "topic" exchange named `wt.messaging`.
- **Routing key** = the address on the envelope, e.g. `"message.created"`. The
  exchange uses it to decide which mailboxes get a copy.
- **Queue** = a mailbox. A worker reads from its queue. We have `wt.indexer` and
  `wt.notifier`.

```
            publish(routingKey="message.created")
                          │
                          ▼
                ┌──────────────────┐
                │  exchange         │   "who wants message.created?"
                │  wt.messaging     │
                └───┬──────────┬────┘
       bound to     │          │   bound to
   "message.created"▼          ▼ "message.created"
            ┌────────────┐  ┌─────────────┐
            │ wt.indexer │  │ wt.notifier │   (queues = mailboxes)
            └────────────┘  └─────────────┘
```

Code: `src/events/topology.js` declares the exchange, queues, and bindings.

### Worker
**A separate program (not the API) that does background jobs by reading from a
queue.** Our workers: `indexer` (writes messages into Elasticsearch for search)
and `notifier` (sends push notifications to other people).

Why separate from the API? So slow work (indexing, pushing to 50,000 people)
doesn't make *your send* slow. Your send finishes the instant the message is saved;
the heavy lifting happens later, elsewhere.

```
npm run worker:indexer     # one program
npm run worker:notifier    # another program
npm run worker:relay       # the relay is also a worker
```

> Restaurant analogy: the waiter (API) takes your order and walks away in 5
> seconds. The cooks (workers) make the food in the back. You're not blocked
> watching them cook.

### Consumer
Just another word for "the part of a worker that **reads** from a queue." A worker
*consumes* events from its queue. (Producer = the part that *writes* events; for us
the relay is the producer.)

### Shard
**A way to split one big pile into N smaller piles so they don't bottleneck.**

Our outbox could be one giant list. But if every send writes to the same single
list, that one spot becomes a traffic jam (in Cassandra, one "partition" lives on
specific machines — hammering one is bad). So we split the outbox into, say, 8
**shards** (piles). Each event goes to one shard based on its chat. The relay reads
all 8.

```
outbox, sharded into 8 piles:
  shard 0: [event] [event]
  shard 1: [event]
  shard 2:
  ...
  shard 7: [event] [event] [event]
```

We pick the shard from the chat id, so all events for one chat land in the same
pile → they stay in order. Code: `shardFor()` in `src/repos/outboxRepo.js`.

> Analogy: instead of one checkout line for the whole store (huge queue), you open
> 8 lines. People are assigned a line; each line moves independently.

### Idempotent / idempotency
**Doing the same thing twice has the same effect as doing it once.** Critical here
because reliable systems sometimes deliver an event *twice* (that's the safe
trade-off — "at least once"). So every consumer is built so a duplicate is
harmless:
- indexer: saves to Elasticsearch under id `chatId:messageId` → a second save just
  overwrites the same record. No duplicate.
- notifier: remembers messageIds it already handled (in Redis) → skips repeats.

> Analogy: an elevator "call" button. Press it 5 times — the elevator still comes
> once. Idempotent.

### Publisher confirm
When the relay hands an event to RabbitMQ, RabbitMQ sends back "got it, saved."
That acknowledgement is a **confirm**. The relay only deletes the outbox row *after*
the confirm — so if RabbitMQ never confirms (it's down), the event stays safe.

### Dead-letter queue (DLQ)
A **"broken mail" bin.** If a worker keeps failing to process an event (a corrupt
payload it can never handle), RabbitMQ moves it to a separate DLQ instead of
retrying forever and clogging the line. You inspect/replay it later.

---

## 3. Flow chart: sending a message (the happy path)

```
You tap "Send"
   │
   ▼
POST /api/wt-message/chats/:id/messages          (lands on, say, instance A)
   │
   ▼
[A] is this chat real & am I allowed?  ──no──▶ 403/404
   │ yes
   ▼
[A] ATOMIC WRITE to Scylla:
       • messages           (the message itself)
       • messages_by_client (idempotency guard — dup sends collapse)
       • outbox             (the "message.created" event, waiting)
   │
   ├──▶ [A] emit "message.new" over Redis ──▶ every online participant's phone
   │        updates INSTANTLY (this is the fast path; not durable, that's fine)
   │
   ▼
HTTP 201 back to you   ← your send is DONE. Everything below is background.
   ·
   ·  (milliseconds later)
   ·
[relay] sees the outbox row → publishes "message.created" to RabbitMQ → deletes row
   │
   ├──▶ [indexer worker] receives it → writes to Elasticsearch (now searchable)
   │
   └──▶ [notifier worker] receives it → pushes a notification to the other people
```

The split is the whole design: **left of the dotted line = instant & in your
request; below it = durable & in the background.**

---

## 4. Flow chart: why Redis (cross-instance)

```
WITHOUT Redis (broken at scale):

  Alice's phone ──ws──▶ instance A          Bob's phone ──ws──▶ instance B
  Alice sends → A emits to its own sockets only → Bob (on B) hears NOTHING ❌


WITH Redis (what we built):

  Alice sends → A emits → ┌─────────┐
                          │  REDIS  │ ──▶ A tells Alice's-side sockets
                          └─────────┘ ──▶ B tells Bob's-side sockets  ✅
```

Proven by `test/phaseA-crossinstance.mjs`.

---

## 5. Flow chart: the broker dies (why the outbox matters)

```
RabbitMQ is DOWN 💥

You send → ATOMIC WRITE (message + outbox row) → HTTP 201   ← you still succeed!
                                  │
                                  ▼
                          outbox row just sits there (safe in the database)
relay tries to publish → fails → does NOT delete → retries with backoff…

        … RabbitMQ comes BACK ▶

relay publishes the waiting row → confirmed → deletes it
indexer/notifier process it → search + notifications catch up
                                  │
                                  ▼
                         NOTHING WAS LOST. ✅
```

Proven by `test/phaseB-resilience.mjs` (we literally `docker stop wtmsg-rabbit`
mid-send and watch it recover).

---

## 6. Sample code, tied to the concepts

These are simplified for reading — the real versions have comments and edge cases.

**(a) The atomic write — message + outbox together** (`messageRepo.js`):
```js
// Build all the rows, then write them in ONE logged batch = all-or-nothing.
const batch = [
  { query: 'INSERT INTO messages (...) VALUES (...)', params: [...] },
];
if (enqueueEvent) {
  batch.push(outbox.insertStatement('message.created', chatId, {
    type: 'message.created', chatId, message,    // the event payload
  }));
}
await cql().batch(batch, { prepare: true });     // atomic: msg + event commit together
```

**(b) Choosing a shard** (`outboxRepo.js`):
```js
export function shardFor(key) {            // key = chatId
  let h = 0;
  for (const ch of String(key)) h = (h * 31 + ch.charCodeAt(0)) | 0;
  return Math.abs(h) % config.outbox.shards;   // → 0..7
}
```

**(c) The relay loop** (`outboxRelay.js`):
```js
while (running) {
  for (let shard = 0; shard < SHARDS; shard++) {
    const rows = await outbox.fetchPending(shard);    // read the to-do list
    for (const ev of rows) {
      await publishEvent(ev.type, ev.payload);        // → RabbitMQ, wait for CONFIRM
      await outbox.remove(ev.shard, ev.eventId);      // safe to delete now
    }
  }
  await sleep(pollMs);                                 // idle a bit, then look again
}
```

**(d) Publishing to RabbitMQ** (`amqp.js`):
```js
export async function publishEvent(routingKey, payload) {
  const ch = await getPublishChannel();                       // a "confirm" channel
  const body = Buffer.from(JSON.stringify(payload));
  await new Promise((resolve, reject) =>
    ch.publish(EXCHANGE, routingKey, body, { persistent: true },
      (err) => err ? reject(err) : resolve()));               // resolves on CONFIRM
}
```

**(e) A worker consuming** (`indexer.js`):
```js
await consume('wt.indexer', async (event) => {
  if (event.type !== 'message.created') return;
  const m = event.message;
  await indexMessageStrict({                 // id = chatId:messageId → idempotent
    chatId: m.chatId, messageId: m.id, body: m.body, /* … */
  });
});
// consume() acks on success, or nacks → DLQ on failure.
```

**(f) The fast realtime path** (`messagingService.js`):
```js
// after the atomic write:
emitToChat(chatId, 'message.new', { message });   // instant, via Redis, to all instances
// NOTE: this is separate from the durable event. Two different jobs, two paths.
```

---

## 7. The mental model to keep

| Thing | One-word job | Lives in |
|------|--------------|----------|
| Instance | handle requests | `server.js` |
| Load balancer (nginx) | spread requests | `infra/nginx` |
| Scylla | remember (truth) | `db/cassandra.js` |
| Redis | broadcast live | `realtime/redisAdapter.js` |
| Outbox | never-lose to-do list | `repos/outboxRepo.js` |
| Relay | outbox → broker | `workers/outboxRelay.js` |
| RabbitMQ (AMQP) | reliable event post office | `events/*.js` |
| Worker / consumer | do background jobs | `workers/indexer.js`, `notifier.js` |
| Shard | split to avoid jams | `shardFor()` |
| Idempotent | safe to repeat | indexer/notifier |

**Two paths, always:**
- **Fast path** (Redis + sockets): instant, ephemeral, "show it now." Loss = a
  blank screen for a second; harmless (history is in Scylla).
- **Durable path** (outbox → RabbitMQ → workers): slower, guaranteed, "make sure
  the follow-up work happens." Loss = a missing notification or un-indexed message;
  NOT acceptable — so this path is built to never lose.

If you remember nothing else: **save once, show fast, guarantee the rest.**

---

# Part II — Deep dives + a real traced message

Sections 1–7 gave you the shape. Now we zoom all the way into the two cleverest
parts (the **outbox atomic-write** and the **relay**), then trace **one real
message** through the live system with actual log lines.

---

## 8. Deep dive: the outbox atomic-write trick

### The problem, stated precisely

Sending a message must cause **two** durable effects:
1. the message is saved, and
2. the `message.created` event eventually reaches RabbitMQ (so search + notifications happen).

Naively you'd write code like this:

```js
await saveMessage(msg);           // (1) write to DB
await rabbitmq.publish(event);    // (2) tell the broker
```

This has a **silent data-loss hole**. Look at the gap between the two lines:

```
   save message ✅
        │
        │  ⟵ 💥 process crashes / RabbitMQ momentarily unreachable HERE
        ▼
   publish event ❌ never happens
```

Result: the message exists, but **no event was ever emitted**. It's never indexed,
nobody is notified — and *nothing in the system knows it's missing*. This is the
classic "dual write" problem: you wrote to two systems (DB + broker) without a way
to make both-or-neither happen.

You can't wrap a database write and a RabbitMQ publish in one transaction — they're
two different systems. So we remove the broker from the critical moment entirely.

### The fix: write the event as DATA, in the same DB write

Instead of publishing to the broker during the send, we **write the event into a
table** (`outbox`) — in the *same atomic database write* as the message. Publishing
to the broker becomes a *separate, later* step (the relay, §9).

```
   ┌──────── ONE ATOMIC WRITE ────────┐
   │  INSERT message                   │   both succeed,
   │  INSERT outbox row (the event)    │   or both fail —
   └───────────────────────────────────┘   never one without the other
```

Now there is **no gap**. If the write succeeds, the event is provably saved
alongside the message. If the process crashes, the outbox row is sitting in the
database waiting. The broker being down at this moment is irrelevant — we're not
talking to it yet.

### "Atomic" in Cassandra = a LOGGED BATCH

Cassandra has no SQL-style transactions, but it has a **logged batch**: a group of
writes it guarantees will *all* eventually apply, or none. That's exactly the
all-or-nothing property we need. Our real code (`src/repos/messageRepo.js`):

```js
const batch = [
  { query: 'INSERT INTO messages (...) VALUES (...)', params: [...] },
];
if (replyToTu) {                       // threaded reply? also index it under its root
  batch.push({ query: 'INSERT INTO replies_by_root (...) VALUES (...)', params: [...] });
}
if (enqueueEvent) {                     // ← the outbox row, in the SAME batch
  batch.push(outbox.insertStatement('message.created', String(chatId), {
    type: 'message.created', chatId: message.chatId, message, occurredAt: now.toISOString(),
  }));
}
await cql().batch(batch, { prepare: true });   // ← atomic: all of these, or none
```

The event's entire payload (the full message) is stored as JSON in the row. The
relay later publishes that payload verbatim — so the relay doesn't need to
understand messages at all; it just ships bytes.

### One subtlety: idempotency still runs first

Just *before* the batch, there's a separate lightweight-transaction (LWT) write to
`messages_by_client` that reserves `(chatId, clientMsgId)` — this is what makes a
retried send return the *same* message instead of creating a duplicate. It can't be
inside the batch (LWTs are single-partition only), so the order is:

```
1. LWT reserve (chatId, clientMsgId)   → if already taken, return the existing msg (duplicate)
2. atomic batch { message [+ reply index] + outbox event }
```

So duplicates are stopped at step 1, and only a genuinely-new message ever reaches
the batch and produces an event.

### Why this is the "gold standard"

This pattern has a name — the **Transactional Outbox** — and it's the standard
answer to "how do I update my database and publish an event without ever losing
one." You chose it over the simpler "just publish and hope" approach. The cost is
one extra table + one relay program; the payoff is **provable zero loss** (which we
demonstrate for real in §10).

---

## 9. Deep dive: the relay

The relay is ~40 lines and does one thing: move events from the outbox table to
RabbitMQ, safely. Its entire correctness rests on the **order of three operations**.

### The golden order: publish → confirm → delete

```
read a pending outbox row
        │
        ▼
publish it to RabbitMQ ──────▶ wait for the broker to CONFIRM "I have it, persisted"
        │                              │
        │                              ▼
        │                       only NOW delete the outbox row
        ▼
(if the confirm never comes — broker down — do NOT delete; try again next loop)
```

Why this exact order matters:

- **If we deleted *before* the confirm** and the broker dropped it → event lost.
- **Because we delete *after* the confirm**, the worst case is: we publish, the
  broker confirms, but we crash before deleting. Next loop we publish the *same*
  event again → a **duplicate**, not a loss. Duplicates are harmless because every
  consumer is idempotent (§2). This is the deliberate trade: we choose
  **"at-least-once"** (maybe twice, never zero) over "at-most-once" (maybe zero).

Real code (`src/workers/outboxRelay.js`):

```js
async function drainShard(shard) {
  for (;;) {
    const rows = await outbox.fetchPending(shard, BATCH);     // oldest first (FIFO)
    if (!rows.length) break;
    for (const ev of rows) {
      await publishEvent(ev.type, ev.payload);   // resolves ONLY on broker confirm
      await outbox.remove(ev.shard, ev.eventId); // safe to delete now
    }
    if (rows.length < BATCH) break;              // shard drained
  }
}
```

### Three more design decisions

**(a) It loops over shards.** The outbox is split into 8 shards (§2 "Shard"). The
relay walks all 8 each pass. Events for one chat share a shard and are stored
oldest-first, so they publish **in order** — message 1 before message 2 in the same
chat.

**(b) It's a singleton.** Run exactly **one** relay process. Two relays would both
read the same shard and double-publish. (Still safe thanks to idempotent consumers —
just wasteful.) Workers like the indexer/notifier are the opposite: run *many*,
because RabbitMQ hands each event to only one of them (a shared queue).

**(c) It backs off when idle and when the broker is down.** If there's nothing to
do, it sleeps `pollMs` (200ms) instead of hammering the DB. If RabbitMQ is down,
`publishEvent` throws, we skip the delete, and a reconnect loop retries with growing
delays (0.5s → 1s → 2s → … capped at 10s) until the broker returns. You'll see this
exact backoff in the real logs in §10.

### Why a separate program at all?

Because its lifecycle is different from the API's. The API serves requests; the
relay drains a queue forever. Separating them means you can restart the API without
stopping delivery, scale them independently, and a bug in one can't take down the
other. This is what "worker" really means: **a long-running background program with
a single job, deployed on its own.**

---

## 10. A real message, traced live

This is not a diagram — it's an actual run against the running system. To make the
normally-invisible outbox step visible, we **stop the relay first**, so the event
has to sit and wait where we can see it.

### Setup
```
chatId    = 2beeb63a-c706-4e90-b831-bb4731c31375
marker    = tracemarker73095        (a unique word so we can search for just this one)
```

### Step 1 — baseline (everything healthy, nothing sent yet)
```
outbox backlog: 0
ES hits for "tracemarker73095": 0
```

### Step 2 — stop the relay
We kill the relay process to *freeze the durable path mid-way*. (In production this
is what a broker outage or a relay crash looks like.)
```
relay stopped
```

### Step 3 — send the message
```
POST /api/wt-message/chats/.../messages
→ { "messageId": "120e08e0-6288-11f1-832d-c004d8f66499" }      ← HTTP SUCCEEDED
```
**The user's send completed normally** even though the durable path is broken. This
is the whole point: the send only depends on the atomic DB write, not on the broker
or the relay.

### Step 4 — look inside the outbox (the event is parked, safe)
```
outbox backlog now: 1

 shard | event_id                             | type
-------+--------------------------------------+-----------------
     5 | 120f4160-6288-11f1-9b2e-a1bd4a71309d | message.created     ← our event, waiting

ES hits for "tracemarker73095": 0          ← NOT indexed yet (relay is down)
```
There it is — the `message.created` event, sitting in **shard 5**, written
atomically with the message. Search has nothing yet because no worker has seen it.
Nothing is lost; it's just paused.

### Step 5 — start the relay
```
relay started
```

### Step 6 — it drains, the whole chain catches up
```
outbox backlog now: 0                       ← published + deleted
ES hits for "tracemarker73095": 1           ← now searchable
```

### Step 7 — the real log lines (one event, three processes, ~20ms)

These are the actual logs, from three separate programs, for our one messageId.
The epoch is `1780847214___` ms; I've annotated the offset:

```
[relay]    +419ms   "amqp connected"                          ← relay reconnects to RabbitMQ
[notifier] +435ms   "notify (stub)"  userId=traceY            ← recipient fan-out fired
                     messageId=120e08e0…  preview="tracemarker73095 traced message"
[notifier] +435ms   "notified"  recipients=1
[relay]    +437ms   "relay flushed"  published=1              ← relay published+deleted the row
[indexer]  +439ms   "indexed"  messageId=120e08e0…           ← written to Elasticsearch
```

Read that top to bottom: the instant the relay reconnected, it published the parked
event; RabbitMQ fanned it to **both** queues; the notifier pushed to recipient
`traceY` and the indexer wrote it to Elasticsearch — **all within ~20 milliseconds**,
with **zero loss** across a full outage of the durable path.

### What this proves
- The **send is decoupled** from the slow path (it succeeded with the relay dead).
- The **outbox holds the event safely** when downstream is unavailable (shard 5).
- The **relay's publish→confirm→delete** drains it the moment it can.
- **Both workers** act on the one event independently (search + notifications).
- The system is **self-healing**: no human, no replay script, no lost message.

You can re-run this yourself: the scripted version is `test/phaseB-resilience.mjs`
(it stops/starts RabbitMQ instead of the relay, same guarantee).

---

## 11. Now you can read the code

With this model, open the files in this order and they'll make sense:
1. `src/services/messagingService.js` — `sendMessage` (the fork: durable vs fast path)
2. `src/repos/messageRepo.js` — `sendIdempotent` (the atomic batch, §8)
3. `src/repos/outboxRepo.js` — `shardFor`, `insertStatement`, `fetchPending`
4. `src/workers/outboxRelay.js` — the loop (§9)
5. `src/events/amqp.js` — `publishEvent` (confirms) and `consume` (ack/nack→DLQ)
6. `src/workers/indexer.js` + `notifier.js` — the two consumers
7. `src/realtime/redisAdapter.js` — the fast cross-instance path

That's the entire system.
