import { Router } from 'express';
import { requireUser } from '../auth/restAuth.js';
import { loadAuthorizedConversation } from '../auth/authz.js';
import * as svc from '../services/messagingService.js';

const router = Router();
router.use(requireUser);

// List my conversations
router.get('/', async (req, res, next) => {
  try { res.json({ conversations: await svc.listConversations(req.userId) }); } catch (e) { next(e); }
});

// Create/get a 1:1 chat (caller is one participant; domain rules enforced upstream)
router.post('/direct', async (req, res, next) => {
  try {
    const { targetUserId, context } = req.body || {};
    if (!targetUserId) return res.status(400).json({ error: 'targetUserId required' });
    const chatId = await svc.createDirect(req.userId, targetUserId, context || {}, req.userId);
    res.status(201).json({ chatId });
  } catch (e) { next(e); }
});

// Create a group chat (creator becomes admin)
router.post('/group', async (req, res, next) => {
  try {
    const { title, participants, context } = req.body || {};
    if (!Array.isArray(participants) || participants.length === 0) {
      return res.status(400).json({ error: 'participants[] required' });
    }
    const chatId = await svc.createGroup(req.userId, participants, title, context || {});
    res.status(201).json({ chatId });
  } catch (e) { next(e); }
});

// Find-or-create + reconcile a GROUP chat for an external group (idempotent).
// Caller MUST be in `participants` (you can only sync a group you belong to) —
// this is also how wtgroups syncs membership: it signs a token for the actor.
router.post('/group/sync', async (req, res, next) => {
  try {
    const { refId, title, participants } = req.body || {};
    if (!refId) return res.status(400).json({ error: 'refId required' });
    const members = Array.isArray(participants) ? participants.map(String) : [];
    if (!members.includes(String(req.userId))) {
      return res.status(403).json({ error: 'actor must be a member of the group' });
    }
    // prune=false: the client only knows a partial member page — never remove.
    const chatId = await svc.syncGroupChat({ refId, title, participants: members, actorId: req.userId, prune: false });
    res.json({ chatId });
  } catch (e) { next(e); }
});

// Which of the given users are currently online (for group "N online" headers).
router.post('/presence', async (req, res, next) => {
  try {
    const ids = Array.isArray(req.body?.userIds) ? req.body.userIds : [];
    const { onlineAmong } = await import('../realtime/presence.js');
    res.json({ online: await onlineAmong(ids) });
  } catch (e) { next(e); }
});

// Authorize every :chatId route — must be a participant
async function authChat(req, res, next) {
  const conv = await loadAuthorizedConversation(req.params.chatId, req.userId);
  if (!conv) return res.status(403).json({ error: 'Forbidden' });
  req.conversation = conv;
  next();
}

// History (?before=) or reconnect resync (?since=)
router.get('/:chatId/messages', authChat, async (req, res, next) => {
  try {
    const { before, since, limit } = req.query;
    const messages = await svc.getMessages(req.params.chatId, { before, since, limit });
    res.json({ messages });
  } catch (e) { next(e); }
});

// Send (idempotent via clientMsgId)
router.post('/:chatId/messages', authChat, async (req, res, next) => {
  try {
    const { clientMsgId, body, type, mediaMeta, attachments, replyTo } = req.body || {};
    if (!clientMsgId) return res.status(400).json({ error: 'clientMsgId required (idempotency key)' });
    const out = await svc.sendMessage({ chatId: req.params.chatId, senderId: req.userId, clientMsgId, type, body, mediaMeta, attachments, replyTo });
    res.status(out.duplicate ? 200 : 201).json(out);
  } catch (e) { next(e); }
});

// Read receipt up to a message id
router.post('/:chatId/read', authChat, async (req, res, next) => {
  try { await svc.markRead(req.params.chatId, req.userId, req.body?.upToId); res.json({ ok: true }); } catch (e) { next(e); }
});

// Delivered receipt up to a message id (also available over the socket)
router.post('/:chatId/delivered', authChat, async (req, res, next) => {
  try { await svc.markDelivered(req.params.chatId, req.userId, req.body?.upToId); res.json({ ok: true }); } catch (e) { next(e); }
});

// The peer's read/delivered cursors (so the client paints ✓/✓✓ ticks on load)
router.get('/:chatId/receipts', authChat, async (req, res, next) => {
  try { res.json(await svc.getReceipts(req.params.chatId, req.userId)); } catch (e) { next(e); }
});

// Edit a message's text (sender-only)
router.patch('/:chatId/messages/:messageId', authChat, async (req, res, next) => {
  try {
    const { body } = req.body || {};
    if (body == null) return res.status(400).json({ error: 'body required' });
    const message = await svc.editMessage(req.params.chatId, req.params.messageId, req.userId, body);
    res.json({ message });
  } catch (e) { next(e); }
});

// Delete a message for everyone (sender-only)
router.delete('/:chatId/messages/:messageId', authChat, async (req, res, next) => {
  try {
    const message = await svc.deleteMessage(req.params.chatId, req.params.messageId, req.userId);
    res.json({ message });
  } catch (e) { next(e); }
});

// Search within a chat
router.get('/:chatId/messages/search', authChat, async (req, res, next) => {
  try { res.json({ results: await svc.searchMessages(req.params.chatId, String(req.query.q || ''), 20) }); } catch (e) { next(e); }
});

// Block (e.g. unfriend) — domain-triggered, but a participant may also do it
router.post('/:chatId/block', authChat, async (req, res, next) => {
  try { await svc.blockChat(req.params.chatId); res.json({ ok: true }); } catch (e) { next(e); }
});

// Reactions (DMs & groups)
router.post('/:chatId/messages/:messageId/reactions', authChat, async (req, res, next) => {
  try { await svc.addReaction(req.params.chatId, req.params.messageId, req.userId, req.body?.emoji); res.json({ ok: true }); } catch (e) { next(e); }
});
router.delete('/:chatId/messages/:messageId/reactions', authChat, async (req, res, next) => {
  try { await svc.removeReaction(req.params.chatId, req.params.messageId, req.userId); res.json({ ok: true }); } catch (e) { next(e); }
});
router.get('/:chatId/messages/:messageId/reactions', authChat, async (req, res, next) => {
  try { res.json({ reactions: await svc.getReactions(req.params.chatId, req.params.messageId) }); } catch (e) { next(e); }
});

// Group membership (any member can add/remove for now; admin-only is a refinement)
router.post('/:chatId/participants', authChat, async (req, res, next) => {
  try {
    const { userId } = req.body || {};
    if (!userId) return res.status(400).json({ error: 'userId required' });
    await svc.addMember(req.params.chatId, req.userId, userId);
    res.json({ ok: true });
  } catch (e) { next(e); }
});

router.delete('/:chatId/participants/:userId', authChat, async (req, res, next) => {
  try { await svc.removeMember(req.params.chatId, req.userId, req.params.userId); res.json({ ok: true }); } catch (e) { next(e); }
});

export default router;
