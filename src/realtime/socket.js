import { config } from '../config/index.js';
import { logger } from '../lib/logger.js';
import { verifyJwt } from '../auth/jwt.js';
import { loadAuthorizedConversation } from '../auth/authz.js';
import { markOnline, markOffline } from './presence.js';

let ioRef = null;
export const getIo = () => ioRef;
export const roomFor = (chatId) => `chat:${chatId}`;
export const userRoomFor = (userId) => `user:${userId}`;

/** Broadcast a payload to everyone in a chat room (used by services in P1+). */
export function emitToChat(chatId, event, payload) {
  ioRef?.to(roomFor(chatId)).emit(event, payload);
}

/** Reach a user on ALL their devices, even when NOT viewing a specific chat —
 *  powers inbox updates, delivered receipts, and in-app banners app-wide. */
export function emitToUser(userId, event, payload) {
  ioRef?.to(userRoomFor(userId)).emit(event, payload);
}

export function setupSocket(io) {
  ioRef = io;

  // The gateway does NOT authenticate websockets — we must do it here.
  io.use((socket, next) => {
    try {
      const token = socket.handshake?.auth?.token || socket.handshake?.query?.token;
      if (token) {
        socket.userId = verifyJwt(token).userId;
        return next();
      }
    } catch {
      /* fall through */
    }
    if (config.socketAuthEnforced) return next(new Error('unauthorized'));
    return next(); // compat mode (SOCKET_AUTH_ENFORCED=false)
  });

  io.on('connection', (socket) => {
    logger.debug({ sid: socket.id, user: socket.userId || '(anon)' }, 'socket connected');
    // Join a per-user room so this device receives inbox/notification events for
    // ALL the user's chats, even ones they haven't opened.
    if (socket.userId) { socket.join(userRoomFor(socket.userId)); markOnline(socket.userId).catch(() => {}); }

    // Authorize before joining: only participants may subscribe to a chat room.
    socket.on('joinChat', async (chatId) => {
      if (!chatId) return;
      const conv = socket.userId ? await loadAuthorizedConversation(chatId, socket.userId) : null;
      if (!conv && config.socketAuthEnforced) {
        logger.warn({ user: socket.userId, chatId }, 'join denied (not a participant)');
        return;
      }
      socket.join(roomFor(chatId));
      // Tell others already in the room that this member is online/present.
      if (socket.userId) socket.to(roomFor(chatId)).emit('presence.update', { chatId, userId: socket.userId, online: true });
    });

    socket.on('leaveChat', (chatId) => { if (chatId) socket.leave(roomFor(chatId)); });

    socket.on('typingStart', (chatId) => socket.to(roomFor(chatId)).emit('typing', { chatId, userId: socket.userId, isTyping: true }));
    socket.on('typingStop', (chatId) => socket.to(roomFor(chatId)).emit('typing', { chatId, userId: socket.userId, isTyping: false }));

    // Receipts over the socket. Payload: { chatId, upToId }. Participant-gated.
    // Lazy import of the service avoids a socket↔service load-time cycle.
    const receipt = (kind) => async (payload) => {
      const { chatId, upToId } = payload || {};
      logger.info({ kind, user: socket.userId || '(anon)', chatId, upToId, sid: socket.id }, 'receipt event received over socket');
      if (!socket.userId || !chatId) {
        logger.warn({ kind, user: socket.userId || '(anon)', chatId }, 'receipt DROPPED: missing userId or chatId');
        return;
      }
      const conv = await loadAuthorizedConversation(chatId, socket.userId);
      if (!conv) {
        logger.warn({ kind, user: socket.userId, chatId }, 'receipt DROPPED: not an authorized participant');
        return;
      }
      const svc = await import('../services/messagingService.js');
      await (kind === 'read' ? svc.markRead : svc.markDelivered)(chatId, socket.userId, upToId);
    };
    socket.on('markRead', receipt('read'));
    socket.on('markDelivered', receipt('delivered'));

    socket.on('disconnect', () => {
      logger.debug({ sid: socket.id }, 'socket disconnected');
      if (!socket.userId) return;
      // Capture the chat rooms before they're torn down, so we can tell peers.
      const chatRooms = [...socket.rooms].filter((r) => r.startsWith('chat:'));
      markOffline(socket.userId).then((nowOffline) => {
        // Only announce offline when the user has NO sockets left (multi-device).
        if (nowOffline) for (const room of chatRooms) socket.to(room).emit('presence.update', { chatId: room.slice(5), userId: socket.userId, online: false });
      }).catch(() => {});
    });
  });
}
