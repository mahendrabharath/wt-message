// Phase A proof: a message sent through instance A must reach a socket connected
// to instance B. That only works if the Redis adapter is bridging instances.
//
// Run: two instances must be listening on :6010 (A) and :6011 (B), both with
// REDIS_URL set. See the npm/run commands in the test runner.
import { io } from 'socket.io-client';
import jwt from 'jsonwebtoken';

const SECRET = 'test-secret-for-wt-message-dev';
const A = 'http://127.0.0.1:6010';
const B = 'http://127.0.0.1:6011';
const userX = 'userX-' + process.pid;
const userY = 'userY-' + process.pid;
const tokenX = jwt.sign({ id: userX }, SECRET);
const tokenY = jwt.sign({ id: userY }, SECRET);

const log = (ok, msg) => console.log(`${ok ? '✅' : '❌'} ${msg}`);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

async function api(base, path, token, body) {
  const res = await fetch(base + path, {
    method: body ? 'POST' : 'GET',
    headers: { 'content-type': 'application/json', authorization: `Bearer ${token}` },
    body: body ? JSON.stringify(body) : undefined,
  });
  return res.json();
}

function connect(base, token) {
  return new Promise((resolve, reject) => {
    const s = io(base, { path: '/wt-message-socket', auth: { token }, transports: ['websocket'], reconnection: false });
    s.on('connect', () => resolve(s));
    s.on('connect_error', reject);
    setTimeout(() => reject(new Error('connect timeout ' + base)), 5000);
  });
}

(async () => {
  let failures = 0;
  // 1. Create a direct chat X<->Y via instance A
  const { chatId } = await api(A, '/api/wt-message/chats/direct', tokenX, { targetUserId: userY });
  log(!!chatId, `direct chat created via instance A → ${chatId}`);
  if (!chatId) process.exit(1);

  // 2. X connects to A, Y connects to B
  const sx = await connect(A, tokenX);
  const sy = await connect(B, tokenY);
  log(true, `X connected to A (${sx.id}), Y connected to B (${sy.id})`);

  // 3. Both join the same room
  const gotOnB = new Promise((resolve) => sy.on('message.new', (p) => resolve(p)));
  const gotOnA = new Promise((resolve) => sx.on('message.new', (p) => resolve(p)));
  sx.emit('joinChat', chatId);
  sy.emit('joinChat', chatId);
  await wait(600); // let joins settle

  // 4. X sends a message THROUGH INSTANCE A
  const text = 'cross-instance hello ' + Date.now();
  await api(A, `/api/wt-message/chats/${chatId}/messages`, tokenX, { clientMsgId: 'c-' + Date.now(), body: text });

  // 5. The proof: Y (on instance B) must receive it
  const bRes = await Promise.race([gotOnB, wait(3000).then(() => null)]);
  const aRes = await Promise.race([gotOnA, wait(100).then(() => null)]);

  if (bRes?.message?.body === text) log(true, 'CROSS-INSTANCE: Y on B received the message sent via A  ← Redis adapter works');
  else { log(false, 'Y on B did NOT receive the message (Redis adapter not bridging)'); failures++; }

  if (aRes?.message?.body === text) log(true, 'same-instance: X on A also received it');
  else { log(false, 'X on A did not receive it'); failures++; }

  sx.close(); sy.close();
  console.log(failures ? `\n${failures} check(s) failed` : '\nPhase A: all checks passed');
  process.exit(failures ? 1 : 0);
})().catch((e) => { console.error('test error:', e.message); process.exit(1); });
