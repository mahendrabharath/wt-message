import { Router } from 'express';
import { requireService } from '../auth/restAuth.js';
import * as svc from '../services/messagingService.js';
import * as reqRepo from '../repos/chatRequestRepo.js';

// Service-to-service surface. Domains (buddy, groups, community) call these to
// create chats / block / handle the request handshake. Auth = shared secret,
// NOT user JWT. Domains have already decided the WHO/WHEN/WHY.
const router = Router();
router.use(requireService);

router.post('/chats', async (req, res, next) => {
  try {
    const { userA, userB, context } = req.body || {};
    if (!userA || !userB) return res.status(400).json({ error: 'userA & userB required' });
    const chatId = await svc.createDirect(userA, userB, context || {}, userA);
    res.status(201).json({ chatId });
  } catch (e) { next(e); }
});

router.post('/chats/:chatId/block', async (req, res, next) => {
  try { await svc.blockChat(req.params.chatId); res.json({ ok: true }); } catch (e) { next(e); }
});

// Domain gets/creates the discussion thread for one of its entities.
router.post('/discussions', async (req, res, next) => {
  try {
    const { context } = req.body || {};
    if (!context?.domain || !context?.refId) return res.status(400).json({ error: 'context {domain, refId} required' });
    const chatId = await svc.getOrCreateDiscussion(context, req.actingUserId);
    res.status(201).json({ chatId });
  } catch (e) { next(e); }
});

// Eager group-chat sync from wtgroups: find-or-create the group's chat and
// reconcile its participants to the supplied member list. actingUserId (the
// admin/creator performing the change) becomes the chat's owner/actor.
router.post('/groups/sync', async (req, res, next) => {
  try {
    const { refId, title, participants } = req.body || {};
    if (!refId) return res.status(400).json({ error: 'refId required' });
    const members = Array.isArray(participants) ? participants.map(String) : [];
    const actorId = req.actingUserId || members[0];
    if (!actorId) return res.status(400).json({ error: 'actingUserId or participants required' });
    const chatId = await svc.syncGroupChat({ refId, title, participants: members, actorId });
    res.status(200).json({ chatId });
  } catch (e) { next(e); }
});

router.post('/requests', async (req, res, next) => {
  try {
    const { from, to, message, context } = req.body || {};
    if (!from || !to) return res.status(400).json({ error: 'from & to required' });
    res.status(201).json(await reqRepo.createRequest(from, to, message || '', context || {}));
  } catch (e) { next(e); }
});

router.get('/requests/:userId', async (req, res, next) => {
  try { res.json({ requests: await reqRepo.listForRecipient(req.params.userId) }); } catch (e) { next(e); }
});

router.post('/requests/:from/:to/status', async (req, res, next) => {
  try { await reqRepo.updateStatus(req.params.from, req.params.to, req.body?.status || 'accepted'); res.json({ ok: true }); } catch (e) { next(e); }
});

export default router;
