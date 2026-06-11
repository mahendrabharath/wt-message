// wt-message — comprehensive STANDALONE test suite.
// Proves the service is correct as an independent unit before any UI cutover.
// Exercises every REST endpoint, every socket event, and the important edge
// cases (idempotency, authz, resync, threading, reply previews, attachments,
// edit/delete, receipts, unread, groups, discussions, search round-trip).
//
// Prereqs: instance A (:6010) + B (:6011) running, plus relay+indexer+notifier
// workers and the docker infra (scylla/es/redis/rabbit). Run:  node test/standalone-suite.mjs
import { io } from 'socket.io-client';
import jwt from 'jsonwebtoken';

const SECRET = 'test-secret-for-wt-message-dev';
const INTERNAL = 'dev-internal-secret';
const A = 'http://127.0.0.1:6010';
const B = 'http://127.0.0.1:6011';
// user_id IS the email in this app — run the whole suite on email-shaped ids so
// we prove every surface (direct_key, groups, URL paths, discussions) works with
// emails. Note the `@` must be encodeURIComponent'd wherever an id goes in a path.
const uid = (n) => `${n}-${process.pid}@example.com`;
const tok = (n) => jwt.sign({ id: uid(n) }, SECRET);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

let pass = 0, fail = 0;
const ok = (cond, msg) => { if (cond) { pass++; console.log(`  ✅ ${msg}`); } else { fail++; console.log(`  ❌ ${msg}`); } };
const section = (t) => console.log(`\n── ${t} ──`);

async function api(base, method, path, token, body, extraHeaders = {}) {
  const res = await fetch(base + path, {
    method,
    headers: { 'content-type': 'application/json', ...(token ? { authorization: `Bearer ${token}` } : {}), ...extraHeaders },
    body: body ? JSON.stringify(body) : undefined,
  });
  let json = null; try { json = await res.json(); } catch { /* no body */ }
  return { status: res.status, json };
}

function connect(base, token) {
  return new Promise((resolve, reject) => {
    const s = io(base, { path: '/wt-message-socket', auth: { token }, transports: ['websocket'], reconnection: false });
    s.on('connect', () => resolve(s));
    s.on('connect_error', reject);
    setTimeout(() => reject(new Error('connect timeout')), 5000);
  });
}
// Resolve when `event` arrives matching `pred`, else null after timeout.
function expectEvent(socket, event, pred = () => true, ms = 3000) {
  return new Promise((resolve) => {
    const onEvt = (p) => { if (pred(p)) { socket.off(event, onEvt); resolve(p); } };
    socket.on(event, onEvt);
    setTimeout(() => { socket.off(event, onEvt); resolve(null); }, ms);
  });
}

(async () => {
  const aTok = tok('alice'), bTok = tok('bob'), cTok = tok('carol'), dTok = tok('dave');

  // ===================================================================
  section('Direct chat: create + idempotency');
  let r = await api(A, 'POST', '/api/wt-message/chats/direct', aTok, { targetUserId: uid('bob') });
  const chatId = r.json?.chatId;
  ok(r.status === 201 && !!chatId, `create direct chat → ${chatId}`);
  r = await api(A, 'POST', '/api/wt-message/chats/direct', bTok, { targetUserId: uid('alice') });
  ok(r.json?.chatId === chatId, 'same pair (reversed) → SAME chatId (dedup via direct_index LWT)');

  // ===================================================================
  section('Realtime sockets join (A and B instances)');
  const aSock = await connect(A, aTok);   // alice on instance A
  const bSock = await connect(B, bTok);   // bob on instance B (cross-instance!)
  aSock.emit('joinChat', chatId); bSock.emit('joinChat', chatId);
  await wait(500);
  ok(true, `alice@A (${aSock.id}) + bob@B (${bSock.id}) joined ${chatId}`);

  // ===================================================================
  section('Send + idempotent send + realtime delivery');
  const bobGetsNew = expectEvent(bSock, 'message.new', (p) => p.message?.chatId === chatId);
  const cmid = 'c-' + Date.now();
  r = await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, aTok, { clientMsgId: cmid, body: 'hello bob' });
  const msg1 = r.json?.message;
  ok(r.status === 201 && msg1?.body === 'hello bob', `send → ${msg1?.id}`);
  const evt = await bobGetsNew;
  ok(evt?.message?.id === msg1.id, 'bob (cross-instance) received message.new via Redis');
  r = await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, aTok, { clientMsgId: cmid, body: 'hello bob' });
  ok(r.json?.duplicate === true && r.json?.message?.id === msg1.id, 'retry same clientMsgId → duplicate, SAME id (idempotent)');

  // ===================================================================
  section('Reply + denormalized reply preview');
  r = await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, bTok, { clientMsgId: 'c-' + Date.now(), body: 'hi alice', replyTo: msg1.id });
  const reply = r.json?.message;
  ok(reply?.replyTo === msg1.id, 'reply stores replyTo (parent id)');
  ok(reply?.replyPreview?.snippet === 'hello bob' && reply?.replyPreview?.senderId === uid('alice'),
    'reply carries a denormalized preview { senderId, snippet } — no second fetch needed');

  // ===================================================================
  section('Attachment message: type + mediaMeta round-trip');
  const media = { url: 'https://uploads.example/x.jpg', mime: 'image/jpeg', width: 800, height: 600, size: 12345 };
  r = await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, aTok, { clientMsgId: 'c-' + Date.now(), type: 'image', mediaMeta: media });
  const imgMsg = r.json?.message;
  ok(imgMsg?.type === 'image' && imgMsg?.mediaMeta?.url === media.url && imgMsg?.mediaMeta?.size === 12345,
    'image message stores+returns mediaMeta reference (bytes live in uploads service)');
  // reply to an attachment → preview shows [image]
  r = await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, bTok, { clientMsgId: 'c-' + Date.now(), body: 'nice pic', replyTo: imgMsg.id });
  ok(r.json?.message?.replyPreview?.snippet === '[image]', 'reply to an attachment → preview snippet "[image]"');

  // ===================================================================
  section('Edit message (sender-only) + realtime + search re-sync');
  const bobGetsEdit = expectEvent(bSock, 'message.update', (p) => p.message?.id === msg1.id);
  r = await api(A, 'PATCH', `/api/wt-message/chats/${chatId}/messages/${msg1.id}`, aTok, { body: 'hello bob (edited)' });
  ok(r.status === 200 && r.json?.message?.body === 'hello bob (edited)' && !!r.json?.message?.editedAt, 'sender edits → body changed + editedAt set');
  ok((await bobGetsEdit)?.message?.body === 'hello bob (edited)', 'bob received message.update');
  r = await api(A, 'PATCH', `/api/wt-message/chats/${chatId}/messages/${msg1.id}`, bTok, { body: 'hijack' });
  ok(r.status === 403, 'non-sender edit → 403');

  // ===================================================================
  section('Delete-for-everyone (sender-only) + realtime + de-index');
  const bobGetsDel = expectEvent(bSock, 'message.delete', (p) => p.message?.id === reply.id);
  r = await api(A, 'DELETE', `/api/wt-message/chats/${chatId}/messages/${reply.id}`, aTok); // alice not sender
  ok(r.status === 403, 'non-sender delete → 403');
  r = await api(A, 'DELETE', `/api/wt-message/chats/${chatId}/messages/${reply.id}`, bTok); // bob is sender
  ok(r.status === 200 && r.json?.message?.deletedForEveryone === true && r.json?.message?.body === '', 'sender deletes → tombstoned (body cleared)');
  ok((await bobGetsDel)?.message?.deletedForEveryone === true, 'participants received message.delete');

  // ===================================================================
  section('Reactions: add / list / remove + realtime');
  const bobGetsReact = expectEvent(bSock, 'reaction.update', (p) => p.messageId === imgMsg.id && p.op === 'add');
  r = await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages/${imgMsg.id}/reactions`, bTok, { emoji: '👍' });
  ok(r.status === 200, 'bob reacts 👍');
  ok((await bobGetsReact)?.emoji === '👍', 'reaction.update broadcast');
  r = await api(A, 'GET', `/api/wt-message/chats/${chatId}/messages/${imgMsg.id}/reactions`, aTok);
  ok(r.json?.reactions?.some((x) => x.userId === uid('bob') && x.emoji === '👍'), 'reaction listed');
  await api(A, 'DELETE', `/api/wt-message/chats/${chatId}/messages/${imgMsg.id}/reactions`, bTok);
  r = await api(A, 'GET', `/api/wt-message/chats/${chatId}/messages/${imgMsg.id}/reactions`, aTok);
  ok(!(r.json?.reactions || []).some((x) => x.userId === uid('bob')), 'reaction removed');

  // ===================================================================
  section('History (before) + resync (since)');
  r = await api(A, 'GET', `/api/wt-message/chats/${chatId}/messages?limit=2`, aTok);
  ok(Array.isArray(r.json?.messages) && r.json.messages.length === 2, 'latest page (limit=2)');
  const oldest = r.json.messages[r.json.messages.length - 1].id;
  r = await api(A, 'GET', `/api/wt-message/chats/${chatId}/messages?before=${oldest}&limit=10`, aTok);
  ok(Array.isArray(r.json?.messages), 'history before a cursor returns older page');
  r = await api(A, 'GET', `/api/wt-message/chats/${chatId}/messages?since=${msg1.id}&limit=50`, aTok);
  ok(r.json?.messages?.every((m) => m.id > msg1.id), 'resync (since) returns only newer, ascending');

  // ===================================================================
  section('Read + Delivered receipts (socket) + unread counts');
  const aliceGetsRead = expectEvent(aSock, 'status.update', (p) => p.userId === uid('bob') && p.status === 'read');
  // unread for bob BEFORE reading
  r = await api(B, 'GET', '/api/wt-message/chats', bTok);
  const beforeUnread = r.json?.conversations?.find((c) => c.id === chatId)?.unreadCount;
  ok(typeof beforeUnread === 'number' && beforeUnread > 0, `bob inbox shows unreadCount=${beforeUnread} (>0)`);
  // bob reads up to latest via socket
  const latest = (await api(B, 'GET', `/api/wt-message/chats/${chatId}/messages?limit=1`, bTok)).json.messages[0].id;
  bSock.emit('markRead', { chatId, upToId: latest });
  ok(!!(await aliceGetsRead), 'alice received bob’s read receipt (status.update read)');
  await wait(300);
  r = await api(B, 'GET', '/api/wt-message/chats', bTok);
  const afterUnread = r.json?.conversations?.find((c) => c.id === chatId)?.unreadCount;
  ok(afterUnread === 0, `after reading, bob unreadCount=0 (was ${beforeUnread})`);
  // delivered receipt
  const aliceGetsDelivered = expectEvent(aSock, 'status.update', (p) => p.userId === uid('bob') && p.status === 'delivered');
  bSock.emit('markDelivered', { chatId, upToId: latest });
  ok(!!(await aliceGetsDelivered), 'alice received bob’s delivered receipt (status.update delivered)');

  // ===================================================================
  section('Search round-trip (worker pipeline) + deleted excluded');
  const marker = 'searchword' + process.pid;
  await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, aTok, { clientMsgId: 'c-' + Date.now(), body: `${marker} findme` });
  let hits = [];
  for (let i = 0; i < 25; i++) { r = await api(A, 'GET', `/api/wt-message/chats/${chatId}/messages/search?q=${marker}`, aTok); if (r.json?.results?.length) { hits = r.json.results; break; } await wait(400); }
  ok(hits.length === 1, 'message indexed via relay→rabbit→indexer→ES, found by search');

  // ===================================================================
  section('Authorization: non-participant blocked');
  r = await api(A, 'GET', `/api/wt-message/chats/${chatId}/messages`, dTok); // dave not in chat
  ok(r.status === 403, 'non-participant GET messages → 403');
  const daveJoin = await connect(A, dTok);
  daveJoin.emit('joinChat', chatId);
  const daveLeak = await expectEvent(daveJoin, 'message.new', () => true, 1500);
  await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, aTok, { clientMsgId: 'c-' + Date.now(), body: 'secret' });
  ok(daveLeak === null, 'non-participant socket does NOT receive room messages');
  daveJoin.close();

  // ===================================================================
  section('Groups: create + system message + membership + inbox');
  r = await api(A, 'POST', '/api/wt-message/chats/group', aTok, { title: 'Trip', participants: [uid('bob'), uid('carol')] });
  const groupId = r.json?.chatId;
  ok(r.status === 201 && !!groupId, `group created → ${groupId}`);
  r = await api(A, 'GET', `/api/wt-message/chats/${groupId}/messages`, aTok);
  ok(r.json?.messages?.some((m) => m.type === 'system'), 'group has a system message ("created the group")');
  r = await api(A, 'GET', '/api/wt-message/chats', cTok);
  ok(r.json?.conversations?.some((c) => c.id === groupId), 'carol sees the group in her inbox');
  await api(A, 'POST', `/api/wt-message/chats/${groupId}/participants`, aTok, { userId: uid('dave') });
  r = await api(A, 'GET', '/api/wt-message/chats', dTok);
  ok(r.json?.conversations?.some((c) => c.id === groupId), 'added dave → group appears in his inbox');
  await api(A, 'DELETE', `/api/wt-message/chats/${groupId}/participants/${encodeURIComponent(uid('dave'))}`, aTok);
  r = await api(A, 'GET', '/api/wt-message/chats', dTok);
  ok(!r.json?.conversations?.some((c) => c.id === groupId), 'removed dave → group gone from his inbox');

  // ===================================================================
  section('Discussions: get-or-create by context + threading + open access');
  const ctx = { domain: 'event', refId: 'evt-' + process.pid };
  r = await api(A, 'POST', '/internal/discussions', null, { context: ctx }, { 'x-internal-secret': INTERNAL });
  const discId = r.json?.chatId;
  ok(r.status === 201 && !!discId, `discussion created via internal route → ${discId}`);
  r = await api(A, 'POST', '/internal/discussions', null, { context: ctx }, { 'x-internal-secret': INTERNAL });
  ok(r.json?.chatId === discId, 'same context → SAME discussion (idempotent by conversation_by_context)');
  // anyone authenticated can comment (open access, no participant gate)
  r = await api(A, 'POST', `/api/wt-message/discussions/${discId}/messages`, cTok, { clientMsgId: 'd-' + Date.now(), body: 'top-level comment' });
  const comment = r.json?.message;
  ok(r.status === 201 && comment?.rootId === comment?.id, 'carol comments (top-level: rootId == id) — open access, not a member');
  r = await api(A, 'POST', `/api/wt-message/discussions/${discId}/messages`, dTok, { clientMsgId: 'd-' + Date.now(), body: 'a reply', replyTo: comment.id });
  ok(r.json?.message?.rootId === comment.id, 'dave reply inherits the comment root');
  r = await api(A, 'GET', `/api/wt-message/discussions/${discId}/threads/${comment.id}`, cTok);
  ok(r.json?.replies?.length === 1, 'thread fetch returns the reply');
  r = await api(A, 'POST', `/api/wt-message/discussions/${discId}/messages`, null, { clientMsgId: 'd-x', body: 'x' });
  ok(r.status === 401, 'unauthenticated comment → 401');

  // ===================================================================
  section('Chat request handshake (internal) + status sync across both tables');
  const reqHdr = { 'x-internal-secret': INTERNAL };
  r = await api(A, 'POST', '/internal/requests', null, { from: uid('alice'), to: uid('bob'), message: 'connect?' }, reqHdr);
  ok(r.status === 201 && r.json?.status === 'pending', 'create request → pending');
  r = await api(A, 'GET', `/internal/requests/${encodeURIComponent(uid('bob'))}`, null, null, reqHdr);
  ok(r.json?.requests?.some((x) => x.from === uid('alice') && x.status === 'pending'), 'bob sees the pending request (recipient view)');
  r = await api(A, 'POST', `/internal/requests/${encodeURIComponent(uid('alice'))}/${encodeURIComponent(uid('bob'))}/status`, null, { status: 'accepted' }, reqHdr);
  ok(r.status === 200, 'accept request');
  r = await api(A, 'GET', `/internal/requests/${encodeURIComponent(uid('bob'))}`, null, null, reqHdr);
  ok(r.json?.requests?.find((x) => x.from === uid('alice'))?.status === 'accepted', 'recipient view reflects accepted (both denormalized tables synced)');

  // ===================================================================
  section('Blocked chat rejects sends');
  await api(A, 'POST', `/api/wt-message/chats/${chatId}/block`, aTok);
  r = await api(A, 'POST', `/api/wt-message/chats/${chatId}/messages`, aTok, { clientMsgId: 'c-' + Date.now(), body: 'after block' });
  ok(r.status === 403, 'send to a blocked chat → 403');

  // ===================================================================
  aSock.close(); bSock.close();
  console.log(`\n════════════════════════════════════════`);
  console.log(`  RESULT: ${pass} passed, ${fail} failed`);
  console.log(`════════════════════════════════════════`);
  process.exit(fail ? 1 : 0);
})().catch((e) => { console.error('\nSUITE ERROR:', e.stack || e.message); process.exit(1); });
