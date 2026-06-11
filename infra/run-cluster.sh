#!/usr/bin/env bash
# Run a local multi-instance wt-message cluster behind an nginx load balancer,
# to prove cross-instance realtime works via the Redis adapter.
#
#   infra/run-cluster.sh
#
# Layout:
#   nginx (:6009)  ──ip_hash──▶  instance A (:6010)
#                                 instance B (:6011)
#   both instances share Redis (socket adapter) + Scylla + ES + RabbitMQ.
#
# Prereqs: `docker compose up -d` (scylla/es/redis/rabbit) already running.
set -euo pipefail
cd "$(dirname "$0")/.."

PIDS=()
cleanup() { echo; echo "stopping cluster…"; kill "${PIDS[@]}" 2>/dev/null || true; docker rm -f wtmsg-nginx 2>/dev/null || true; }
trap cleanup EXIT INT TERM

echo "▶ instance A on :6010"
INSTANCE_ID=A PORT=6010 node src/server.js & PIDS+=($!)

echo "▶ instance B on :6011"
INSTANCE_ID=B PORT=6011 node src/server.js & PIDS+=($!)

sleep 4

echo "▶ nginx LB on :6009"
docker run --rm --name wtmsg-nginx \
  -p 6009:6009 \
  -v "$PWD/infra/nginx/nginx.conf:/etc/nginx/nginx.conf:ro" \
  --add-host host.docker.internal:host-gateway \
  nginx:1.27-alpine & PIDS+=($!)

echo
echo "✅ cluster up:  http://localhost:6009/api/messaging/health"
echo "   (Ctrl-C to stop everything)"
wait
