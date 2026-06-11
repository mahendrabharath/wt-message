// Helper for the live trace: creates a chat (or reuses one passed in) and sends
// ONE message with a marker word. Prints chatId / messageId / marker so the shell
// can grep logs and query ES/outbox.
import jwt from 'jsonwebtoken';
const SECRET = 'test-secret-for-wt-message-dev';
const A = 'http://127.0.0.1:6010';
const X = 'traceX', Y = 'traceY';
const tok = jwt.sign({ id: X }, SECRET);
const api = async (p, b) => (await fetch(A + p, { method: b ? 'POST' : 'GET', headers: { 'content-type': 'application/json', authorization: `Bearer ${tok}` }, body: b ? JSON.stringify(b) : undefined })).json();

const mode = process.argv[2];           // 'create' | 'send'
if (mode === 'create') {
  const { chatId } = await api('/api/wt-message/chats/direct', { targetUserId: Y });
  console.log(chatId);
} else if (mode === 'send') {
  const chatId = process.argv[3];
  const marker = process.argv[4];
  const out = await api(`/api/wt-message/chats/${chatId}/messages`, { clientMsgId: 'trace-' + marker, body: `${marker} traced message` });
  console.log(JSON.stringify({ chatId, messageId: out.message?.id, marker }));
} else if (mode === 'search') {
  const chatId = process.argv[3], marker = process.argv[4];
  const r = await api(`/api/wt-message/chats/${chatId}/messages/search?q=${marker}`);
  console.log(JSON.stringify({ hits: (r.results || []).length }));
}
