# ─────────────────────────────────────────────────────────────────────────────
# wt-message SERVICE image.
#
# This Dockerfile containerises the wt-message Node application ONLY
# (the API server + its background workers: indexer / notifier / outboxRelay).
#
# It does NOT provision infrastructure. The apps wt-message depends on
# (ScyllaDB, Elasticsearch, Redis, RabbitMQ) are pulled as prebuilt images by
# docker-compose.yml (dev) / ../docker-compose.prod.yml (prod). Keep that split:
#   - Dockerfile        → builds the wt-message service
#   - docker-compose.*  → runs the backing infra apps
#
# One image, four entrypoints — compose overrides `command` per process:
#   server   : node src/server.js            (default, below)
#   indexer  : node src/workers/indexer.js
#   notifier : node src/workers/notifier.js
#   relay    : node src/workers/outboxRelay.js
# ─────────────────────────────────────────────────────────────────────────────
FROM node:20-alpine

WORKDIR /app

# Install production deps only (drops nodemon and other devDependencies).
# npm ci is reproducible against the committed package-lock.json.
COPY package.json package-lock.json ./
RUN npm ci --omit=dev

# App source (ESM — "type": "module", no build step).
COPY . .

# Run as a non-root user.
RUN addgroup -g 1001 -S nodejs && adduser -S nodejs -u 1001 \
    && chown -R nodejs:nodejs /app
USER nodejs

ENV NODE_ENV=production
EXPOSE 6010

# Liveness: the service's own health route (also checks outbox backlog).
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD wget -qO- http://127.0.0.1:6010/api/wt-message/health >/dev/null 2>&1 || exit 1

CMD ["node", "src/server.js"]
