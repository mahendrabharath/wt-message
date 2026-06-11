// Phase B+C proof: a sent message must travel the durable path
//   send → Scylla outbox (atomic) → relay → RabbitMQ → indexer → Elasticsearch
// and the notifier must fan out to the recipient. We assert by searching ES
// (which is ONLY populated by the worker now, not inline) and by reporting the
// messageId so the runner can grep the notifier log.
import jwt from 'jsonwebtoken';

const SECRET = 'test-secret-for-wt-message-dev';
const A = 'http://127.0.0.1:6010';
const userX = 'pbcX-' + process.pid;
const userY = 'pbcY-' + process.pid;
const tokenX = jwt.sign({ id: userX }, SECRET);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (ok, m) => console.log(`${ok ? '✅' : '❌'} ${m}`);

async function api(path, token, body, method) {
  const res = await fetch(A + path, {
    method: method || (body ? 'POST' : 'GET'),
    headers: { 'content-type': 'application/json', authorization: `Bearer ${token}` },
    body: body ? JSON.stringify(body) : undefined,
  });
  return res.json();
}

(async () => {
  let fail = 0;
  const { chatId } = await api('/api/wt-message/chats/direct', tokenX, { targetUserId: userY });
  log(!!chatId, `direct chat → ${chatId}`);

  const token = 'pipelineproof' + process.pid;          // unique searchable word
  const body = `${token} hello from the durable path`;
  const out = await api(`/api/wt-message/chats/${chatId}/messages`, tokenX, { clientMsgId: 'pbc-' + Date.now(), body });
  log(!!out.message?.id, `message sent → ${out.message?.id}`);
  console.log(`MSGID=${out.message?.id}`); // for the runner to grep notifier log

  // Search hits ES, which is now populated ONLY by the indexer worker.
  let found = null;
  for (let i = 0; i < 25; i++) {
    const r = await api(`/api/wt-message/chats/${chatId}/messages/search?q=${token}`, tokenX);
    if (r.results?.length) { found = r.results[0]; break; }
    await wait(400);
  }
  if (found && found.messageId === out.message.id) log(true, `INDEXED via worker pipeline (found in ES after ${'~'}): "${found.body.slice(0, 30)}…"`);
  else { log(false, 'message never reached Elasticsearch via the worker pipeline'); fail++; }

  console.log(fail ? `\n${fail} check(s) failed` : '\nPhase B+C: ES pipeline passed');
  process.exit(fail ? 1 : 0);
})().catch((e) => { console.error('test error:', e.message); process.exit(1); });
