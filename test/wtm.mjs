#!/usr/bin/env node
// wtm — a tiny CLI to drive wt-message by hand (for testing + watching the UIs).
//
// Auth note: there are TWO kinds of caller.
//   • a USER (send, list, history, chat) → authenticates with a Bearer JWT
//   • a DOMAIN/service (request handshake, internal chat create) → uses the
//     shared internal secret (x-internal-secret). In real life buddy/community
//     call these, not an end user.
//
// Usage:
//   node test/wtm.mjs token   <user>
//   node test/wtm.mjs chat    <fromUser> <toUser>                  → create/get a 1:1 chat
//   node test/wtm.mjs send    <user> <chatId> "<text>"            → send a message
//   node test/wtm.mjs list    <user>                              → inbox (with unread)
//   node test/wtm.mjs history <user> <chatId>                     → messages in a chat
//   node test/wtm.mjs request <fromUser> <toUser> "<message>"     → create a chat REQUEST
//   node test/wtm.mjs requests <user>                             → list requests TO a user
//   node test/wtm.mjs accept  <fromUser> <toUser>                 → accept a request
import jwt from 'jsonwebtoken';

const BASE = process.env.WTM_BASE || 'http://localhost:6010';
const SECRET = process.env.JWT_SECRET || 'test-secret-for-wt-message-dev';
const INTERNAL = process.env.INTERNAL_SERVICE_SECRET || 'dev-internal-secret';

const token = (user) => jwt.sign({ id: user }, SECRET);
const pretty = (o) => console.log(JSON.stringify(o, null, 2));

async function call(method, path, { user, internal, body } = {}) {
  const headers = { 'content-type': 'application/json' };
  if (user) headers.authorization = `Bearer ${token(user)}`;
  if (internal) headers['x-internal-secret'] = INTERNAL;
  const res = await fetch(BASE + path, { method, headers, body: body ? JSON.stringify(body) : undefined });
  let json = null; try { json = await res.json(); } catch { /* none */ }
  return { status: res.status, json };
}

const [cmd, ...a] = process.argv.slice(2);

const run = {
  async token([user]) { console.log(token(user)); },

  async chat([from, to]) {
    const r = await call('POST', '/api/wt-message/chats/direct', { user: from, body: { targetUserId: to } });
    console.log(`status ${r.status}`); pretty(r.json);
  },

  async send([user, chatId, ...rest]) {
    const text = rest.join(' ');
    const clientMsgId = 'cli-' + user + '-' + text.length + '-' + text.slice(0, 8);
    const r = await call('POST', `/api/wt-message/chats/${chatId}/messages`, { user, body: { clientMsgId, body: text } });
    console.log(`status ${r.status}`); pretty(r.json);
  },

  async list([user]) {
    const r = await call('GET', '/api/wt-message/chats', { user });
    console.log(`status ${r.status}`);
    for (const c of r.json?.conversations || []) {
      console.log(`  ${c.id}  [${c.type}]  unread=${c.unreadCount}  last="${c.lastMessage?.preview || ''}"`);
    }
  },

  async history([user, chatId]) {
    const r = await call('GET', `/api/wt-message/chats/${chatId}/messages?limit=20`, { user });
    console.log(`status ${r.status}`);
    for (const m of (r.json?.messages || []).slice().reverse()) {
      console.log(`  ${m.senderId}: ${m.deletedForEveryone ? '(deleted)' : (m.body || `[${m.type}]`)}`);
    }
  },

  // chat REQUEST handshake (domain → service)
  async request([from, to, ...rest]) {
    const message = rest.join(' ');
    const r = await call('POST', '/internal/requests', { internal: true, body: { from, to, message } });
    console.log(`status ${r.status}`); pretty(r.json);
  },
  async requests([user]) {
    const r = await call('GET', `/internal/requests/${user}`, { internal: true });
    console.log(`status ${r.status}`); pretty(r.json);
  },
  async accept([from, to]) {
    const r = await call('POST', `/internal/requests/${from}/${to}/status`, { internal: true, body: { status: 'accepted' } });
    console.log(`status ${r.status}`); pretty(r.json);
  },
};

if (!run[cmd]) {
  console.log('commands: token | chat | send | list | history | request | requests | accept');
  console.log('example:  node test/wtm.mjs chat alice bob');
  process.exit(1);
}
run[cmd](a).catch((e) => { console.error('error:', e.message); process.exit(1); });
