import { Router } from 'express';
import { requireUser } from '../auth/restAuth.js';
import * as svc from '../services/messagingService.js';
import * as convo from '../repos/conversationRepo.js';

// Event / community comment threads. ACCESS MODEL: open + domain-authorized.
// We authenticate the user (requireUser) but do NOT participant-gate — a
// discussion has no stored member list. The DOMAIN (event/community service)
// controls who is handed the discussion chatId and may add its own gate. A
// stricter capability token can be layered later without changing this shape.
const router = Router();
router.use(requireUser);

async function asDiscussion(req, res, next) {
  const conv = await convo.getById(req.params.chatId);
  if (!conv || conv.type !== 'discussion') return res.status(404).json({ error: 'discussion not found' });
  if (conv.status !== 'active') return res.status(403).json({ error: 'discussion closed' });
  req.conversation = conv;
  next();
}

// Top-level comments (history / resync)
router.get('/:chatId/messages', asDiscussion, async (req, res, next) => {
  try {
    const { before, since, limit } = req.query;
    res.json({ messages: await svc.getMessages(req.params.chatId, { before, since, limit }) });
  } catch (e) { next(e); }
});

// Post a comment (or reply via replyTo)
router.post('/:chatId/messages', asDiscussion, async (req, res, next) => {
  try {
    const { clientMsgId, body, replyTo } = req.body || {};
    if (!clientMsgId) return res.status(400).json({ error: 'clientMsgId required' });
    const out = await svc.sendMessage({ chatId: req.params.chatId, senderId: req.userId, clientMsgId, type: 'text', body, replyTo });
    res.status(out.duplicate ? 200 : 201).json(out);
  } catch (e) { next(e); }
});

// Replies under one comment (thread)
router.get('/:chatId/threads/:rootId', asDiscussion, async (req, res, next) => {
  try { res.json({ replies: await svc.getThreadReplies(req.params.chatId, req.params.rootId) }); } catch (e) { next(e); }
});

// Reactions
router.post('/:chatId/messages/:messageId/reactions', asDiscussion, async (req, res, next) => {
  try { await svc.addReaction(req.params.chatId, req.params.messageId, req.userId, req.body?.emoji); res.json({ ok: true }); } catch (e) { next(e); }
});
router.delete('/:chatId/messages/:messageId/reactions', asDiscussion, async (req, res, next) => {
  try { await svc.removeReaction(req.params.chatId, req.params.messageId, req.userId); res.json({ ok: true }); } catch (e) { next(e); }
});
router.get('/:chatId/messages/:messageId/reactions', asDiscussion, async (req, res, next) => {
  try { res.json({ reactions: await svc.getReactions(req.params.chatId, req.params.messageId) }); } catch (e) { next(e); }
});

export default router;
