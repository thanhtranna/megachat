#!/bin/bash
# Initialize NATS JetStream streams for MegaChat
# Usage: ./scripts/setup-nats.sh [NATS_URL]
set -euo pipefail

NATS_URL="${1:-nats://localhost:4222}"

echo "=== Setting up NATS JetStream Streams ==="
echo "NATS URL: ${NATS_URL}"

# Chat messages stream
# Partitioned by room_id via subject hierarchy
nats stream add CHAT \
  --server="${NATS_URL}" \
  --subjects="chat.room.>" \
  --retention=limits \
  --max-msgs-per-subject=10000 \
  --max-bytes=50GB \
  --max-age=168h \
  --storage=file \
  --replicas=3 \
  --discard=old \
  --dupe-window=2m \
  --max-msg-size=1MB \
  --no-deny-delete \
  --no-deny-purge \
  2>/dev/null || nats stream update CHAT --server="${NATS_URL}" --force

echo "✓ CHAT stream created"

# Push delivery stream
nats stream add PUSH \
  --server="${NATS_URL}" \
  --subjects="push.deliver.>" \
  --retention=work \
  --max-bytes=10GB \
  --max-age=1h \
  --storage=memory \
  --replicas=3 \
  --discard=old \
  --max-msg-size=1MB \
  2>/dev/null || nats stream update PUSH --server="${NATS_URL}" --force

echo "✓ PUSH stream created"

# Presence sync stream
nats stream add PRESENCE \
  --server="${NATS_URL}" \
  --subjects="presence.update.>" \
  --retention=limits \
  --max-msgs-per-subject=1 \
  --max-bytes=1GB \
  --max-age=5m \
  --storage=memory \
  --replicas=3 \
  --discard=old \
  2>/dev/null || nats stream update PRESENCE --server="${NATS_URL}" --force

echo "✓ PRESENCE stream created"

# === Consumers ===

# Chat service consumer (durable, load-balanced)
nats consumer add CHAT chat-service \
  --server="${NATS_URL}" \
  --filter="chat.room.>" \
  --deliver=all \
  --ack=explicit \
  --wait=30s \
  --max-deliver=5 \
  --replay=instant \
  --pull \
  --max-pending=1000 \
  2>/dev/null || echo "consumer chat-service exists"

echo "✓ chat-service consumer created"

# Push service consumer
nats consumer add PUSH push-service \
  --server="${NATS_URL}" \
  --filter="push.deliver.>" \
  --deliver=all \
  --ack=explicit \
  --wait=10s \
  --max-deliver=3 \
  --replay=instant \
  --pull \
  --max-pending=5000 \
  2>/dev/null || echo "consumer push-service exists"

echo "✓ push-service consumer created"

echo ""
echo "=== NATS JetStream setup complete ==="
nats stream ls --server="${NATS_URL}"
