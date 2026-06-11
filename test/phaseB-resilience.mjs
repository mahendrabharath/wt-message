// The "never lose a message" proof. Steps:
//   1. Stop RabbitMQ.
//   2. Send a message → it commits to Scylla + sits in the OUTBOX (broker is down,
//      so it can't be published yet). The user's send still SUCCEEDS.
//   3. Confirm it is NOT yet in Elasticsearch (the durable path is stalled).
//   4. Start RabbitMQ → the relay republishes the pending outbox row, the indexer
//      consumes it, and it lands in ES. Nothing was lost.
// The runner controls docker start/stop around the phases via the SIGNAL files.
import { execSync } from 'node:child_process';
import jwt from 'jsonwebtoken';

const SECRET = 'test-secret-for-wt-message-dev';
const A = 'http://127.0.0.1:6010';
const userX = 'resX-' + process.pid;
const userY = 'resY-' + process.pid;
const tokenX = jwt.sign({ id: userX }, SECRET);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (ok, m) => console.log(`${ok ? '✅' : '❌'} ${m}`);
const docker = (cmd) => execSync(`docker ${cmd}`, { stdio: 'pipe' }).toString().trim();

async function api(path, token, body) {
  const res = await fetch(A + path, {
    method: body ? 'POST' : 'GET',
    headers: { 'content-type': 'application/json', authorization: `Bearer ${token}` },
    body: body ? JSON.stringify(body) : undefined,
  });
  return res.json();
}
const search = async (chatId, q) => (await api(`/api/wt-message/chats/${chatId}/messages/search?q=${q}`, tokenX)).results || [];

(async () => {
  let fail = 0;
  const { chatId } = await api('/api/wt-message/chats/direct', tokenX, { targetUserId: userY });
  log(!!chatId, `direct chat → ${chatId}`);

  console.log('\n⏸  stopping RabbitMQ…');
  docker('stop wtmsg-rabbit');
  await wait(2000);

  const token = 'resilience' + process.pid;
  const out = await api(`/api/wt-message/chats/${chatId}/messages`, tokenX, { clientMsgId: 'res-' + Date.now(), body: `${token} survived a broker outage` });
  log(!!out.message?.id, `message SENT while broker DOWN (user got 2xx) → ${out.message?.id}`);

  await wait(2500);
  const before = await search(chatId, token);
  log(before.length === 0, `not in ES yet (durable path stalled, broker down) — results=${before.length}`);
  if (before.length !== 0) fail++;

  console.log('\n▶  starting RabbitMQ…');
  docker('start wtmsg-rabbit');

  let found = null;
  for (let i = 0; i < 60; i++) { // up to ~30s for broker to come back + drain
    const r = await search(chatId, token);
    if (r.length) { found = r[0]; break; }
    await wait(500);
  }
  if (found?.messageId === out.message.id) log(true, 'after broker RECOVERED: relay drained outbox → indexed in ES. NOTHING LOST.');
  else { log(false, 'message did NOT recover into ES after broker restart'); fail++; }

  console.log(fail ? `\n${fail} check(s) failed` : '\nPhase B resilience: PASSED (zero message loss across a broker outage)');
  process.exit(fail ? 1 : 0);
})().catch((e) => { console.error('test error:', e.message); process.exit(1); });
