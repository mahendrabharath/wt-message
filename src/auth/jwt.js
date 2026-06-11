import jwt from 'jsonwebtoken';
import { config } from '../config/index.js';

/**
 * Verify a user JWT and extract the user id. We validate the token OURSELVES
 * (not blindly trusting a gateway-injected header), so the service is safe even
 * if its port is reachable directly. Tokens carry id/userId/_id (see wtb signToken).
 */
export function verifyJwt(token) {
  // Try each configured secret (real auth/gateway secret + dev/test secret).
  let decoded = null, lastErr = null;
  for (const secret of config.jwtSecrets) {
    try { decoded = jwt.verify(token, secret); break; } catch (e) { lastErr = e; }
  }
  if (!decoded) throw lastErr || new Error('invalid token');
  // Identity = EMAIL (the app's chosen user_id). Real auth tokens carry it in the
  // `email` claim; our dev/test tokens put an email in `id`. Prefer email, then
  // fall back so both work.
  const userId = decoded.email || decoded.sub || decoded.id || decoded.userId || decoded._id;
  if (!userId) throw new Error('token missing user id');
  return { userId: String(userId), decoded };
}

/** Pull a bearer token from an HTTP request or a socket handshake. */
export function tokenFromAuthHeader(authHeader = '') {
  if (authHeader.startsWith('Bearer ')) return authHeader.slice(7);
  return authHeader || '';
}
