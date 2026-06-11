import * as convo from '../repos/conversationRepo.js';

/**
 * Authorization gate: returns the conversation only if `userId` is a participant.
 * Authentication says WHO you are; this says WHETHER you may touch this chat.
 */
export async function loadAuthorizedConversation(chatId, userId) {
  if (!userId) return null;
  const conversation = await convo.getById(chatId);
  if (!conversation) return null;
  const allowed = await convo.isParticipant(chatId, userId);
  return allowed ? conversation : null;
}
