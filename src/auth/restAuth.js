import { verifyJwt, tokenFromAuthHeader } from './jwt.js';
import { config } from '../config/index.js';

/** Client REST routes: require a valid user JWT; attach req.userId. */
export function requireUser(req, res, next) {
  try {
    const token = tokenFromAuthHeader(req.headers.authorization) || req.headers['x-access-token'] || '';
    if (!token) return res.status(401).json({ error: 'Unauthorized', message: 'No token' });
    req.userId = verifyJwt(token).userId;
    return next();
  } catch {
    return res.status(401).json({ error: 'Unauthorized', message: 'Invalid token' });
  }
}

/**
 * Internal service-to-service routes (domains -> /internal/*). Not user-auth:
 * a shared secret + an explicit acting user in the body. Distinct from user JWT.
 */
export function requireService(req, res, next) {
  const secret = req.headers['x-internal-secret'];
  if (!config.internalSecret || secret !== config.internalSecret) {
    return res.status(403).json({ error: 'Forbidden', message: 'Bad service secret' });
  }
  req.actingUserId = req.body?.actingUserId ? String(req.body.actingUserId) : null;
  return next();
}
