import pino from 'pino';
import { isProd } from '../config/index.js';

export const logger = pino({
  level: isProd ? 'info' : 'debug',
  base: { service: 'wt-message' },
});
