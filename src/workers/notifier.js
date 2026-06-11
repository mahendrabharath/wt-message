// Notifier worker — consumes message.created and fans out push notifications to
// every recipient EXCEPT the sender. This is where big-group fan-out belongs:
// a 50k-member chat does 50k pushes here, off the sender's request thread.
//
// Idempotent: a Redis "seen" guard keyed by messageId means a redelivered event
// won't double-notify. Delivery itself is a stub (logs, or POSTs to a webhook if
// NOTIFY_WEBHOOK_URL is set) — wire it to FCM/APNs / the notifications service.
import http from 'node:http';
import { Redis } from 'ioredis';
import { connectCassandra, shutdownCassandra } from '../db/cassandra.js';
import { consume, connectAmqp, closeAmqp } from '../events/amqp.js';
import { QUEUES } from '../events/topology.js';
import * as convo from '../repos/conversationRepo.js';
import { config } from '../config/index.js';
import { logger } from '../lib/logger.js';

const redis = config.redis.url ? new Redis(config.redis.url, { maxRetriesPerRequest: null }) : null;

/** True the first time we see this messageId; false on a duplicate (24h window). */
async function firstTime(messageId) {
  if (!redis) return true; // no dedup store → at-least-once (still safe-ish)
  const set = await redis.set(`notif:seen:${messageId}`, '1', 'EX', 86400, 'NX');
  return set === 'OK';
}

async function deliver(userId, event) {
  const m = event.message;
  const preview = m.type === 'text' ? (m.body || '').slice(0, 140) : `[${m.type}]`;

  // No webhook configured → stub (log only).
  if (!config.notifications.webhookUrl) {
    logger.info({ to: userId, preview }, 'notify (stub)');
    return;
  }

  // Hand off to wtb's notification service, which resolves the recipient's FCM
  // token BY EMAIL and delivers via Firebase. We send only the data wt-message
  // owns (ids + preview); identity/token lookup + Firebase is wtb's job. FCM
  // `data` values must be strings. Best-effort: a missing token / transient
  // failure is logged, never thrown — push isn't worth DLQ-ing (the message is
  // already saved + delivered over the socket).
  try {
    const res = await postJson(config.notifications.webhookUrl, {
      email: userId,                 // recipient — wt-message keys by email
      title: 'New message',
      body: preview,
      data: {
        chatId: String(m.chatId), messageId: String(m.id),
        senderId: String(m.senderId), type: String(m.type), source: 'wt-message',
      },
    });
    if (res.status >= 200 && res.status < 300) logger.debug({ to: userId, messageId: m.id }, 'push sent');
    else logger.warn({ to: userId, status: res.status, body: res.body.slice(0, 120) }, 'push non-2xx (best-effort)');
  } catch (e) {
    logger.warn({ to: userId, err: e.message }, 'push failed (best-effort)');
  }
}

/** POST JSON via Node's http (NOT fetch — undici blocks "unsafe" ports like 6000). */
function postJson(urlStr, body) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const data = Buffer.from(JSON.stringify(body));
    const req = http.request(
      { hostname: u.hostname, port: u.port, path: u.pathname + u.search, method: 'POST',
        headers: { 'content-type': 'application/json', 'content-length': data.length } },
      (res) => { let b = ''; res.on('data', (c) => { b += c; }); res.on('end', () => resolve({ status: res.statusCode, body: b })); },
    );
    req.on('error', reject);
    req.setTimeout(8000, () => req.destroy(new Error('push timeout')));
    req.write(data);
    req.end();
  });
}

async function handle(event) {
  if (event.type !== 'message.created') return;
  const m = event.message;
  if (!(await firstTime(m.id))) { logger.debug({ messageId: m.id }, 'notify skipped (duplicate)'); return; }

  // Open discussions have no participant list — the domain owns their notifications.
  const participantIds = await convo.getParticipantIds(m.chatId);
  const recipients = participantIds.filter((id) => id !== m.senderId);
  for (const userId of recipients) await deliver(userId, event);
  logger.debug({ messageId: m.id, recipients: recipients.length }, 'notified');
}

async function main() {
  await connectCassandra();
  await connectAmqp();
  await consume(QUEUES.notifier.name, handle, { prefetch: 50 });
  logger.info('notifier worker ready');
}

const shutdown = async () => { try { await redis?.quit(); } catch { /* ignore */ } await closeAmqp(); await shutdownCassandra(); process.exit(0); };
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

main().catch((e) => { logger.error({ err: e.message }, 'notifier failed to start'); process.exit(1); });
