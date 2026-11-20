# MegaChat — Project Overview

## What Is It?

MegaChat is a **real-time messaging prototype** with design targets of 50 million DAU and 500K RPS. These are unverified capacity targets. The default runtime uses Go services; Rust presence and push are experimental alternatives. See [measured benchmarks](BENCHMARKS.md), [operations](OPERATIONS.md), and the [HTTP contract](api/openapi.json).

---

## Services at a Glance

| Service              | Language | Port | Role                                          |
| -------------------- | -------- | ---- | --------------------------------------------- |
| **Gateway**          | Go       | 8080 | WebSocket server, auth, connection management |
| **Chat Service**     | Go       | 8081 | Message routing, persistence, room management |
| **Presence Service** | Go       | 8082 | Online/typing status coordinator              |
| **Push Service**     | Go       | 8083 | Fan-out delivery engine                       |
| **Rust Presence**    | Rust     | 8182 | High-perf CRDT presence engine (DashMap)      |
| **Rust Push**        | Rust     | 8183 | High-perf Tokio-based fan-out                 |

All services sit behind an **Envoy L7 edge proxy** (port 80) that handles TLS, rate limiting, and routing.

---

## Infrastructure Dependencies

| Component          | Purpose                                     | Local Port  |
| ------------------ | ------------------------------------------- | ----------- |
| **NATS JetStream** | Message bus (partitioned by `room_id`)      | 4222 / 8222 |
| **ScyllaDB**       | Persistent message store (time-series, CQL) | 9042        |
| **Redis Cluster**  | Sessions, presence bitmaps, message cache   | 6379        |
| **MinIO**          | Object storage for media/attachments        | 9000 / 9001 |
| **Prometheus**     | Metrics collection                          | 9090        |
| **Grafana**        | Dashboards                                  | 3000        |
| **Jaeger**         | Distributed tracing                         | 16686       |

---

## Message Hot Path (target: < 5ms p99)

```
Client WebSocket
    → Gateway: auth + ULID assignment
    → NATS JetStream (subject: chat.room.{room_id})
    → Chat Service: persist to ScyllaDB + update Redis cache
    → Push Service: fan-out to all room members' gateway connections
    → Recipient WebSocket
```

---

## Key Design Decisions (see `docs/ADR.md` for full rationale)

| Decision                | Choice                  | Why                                                                                 |
| ----------------------- | ----------------------- | ----------------------------------------------------------------------------------- |
| Message bus             | NATS JetStream          | Sub-ms latency, simpler ops than Kafka, subject routing maps to rooms               |
| Message store           | ScyllaDB                | 10× Cassandra throughput/node, CQL compatible, ideal for time-series                |
| Presence + push engines | Rust (Tokio)            | Zero GC pauses, ~200 bytes/user, DashMap for concurrent access                      |
| WS connection hub       | 256-shard RWMutex map   | Eliminates lock contention at 100K+ concurrent connections                          |
| Message IDs             | ULID                    | Lexicographically sortable, globally unique, embeds timestamp                       |
| Internal auth           | Shared-secret header    | Lightweight service-to-service protection (`X-Internal-Token`)                      |
| Resilience              | Retry + circuit breaker | Per-dependency `gobreaker` + decorrelated jitter backoff in `internal/common/httpx` |

---

## Repository Structure

```
megachat/
├── cmd/                    # Service entry points (one per service)
├── internal/
│   ├── gateway/            # WS handler, middleware, sharded hub
│   ├── chat/               # Message service + ScyllaDB/Redis repo
│   ├── presence/           # LWW presence store + CRDT
│   ├── push/               # Fan-out engine (direct / batched / tiered)
│   └── common/             # auth, config, httpx, metrics, tracing, logger
├── rust-services/
│   ├── presence/           # Rust CRDT presence (DashMap)
│   └── push/               # Rust Tokio push fan-out
├── deployments/
│   ├── docker/             # Dockerfiles + Compose files
│   └── k8s/                # Kubernetes manifests (base + overlays)
├── configs/                # Envoy config, Grafana dashboard
├── tests/load/             # k6 load test scripts
├── docs/                   # ADR.md + this file
├── run-local.sh            # One-command local dev runner
└── Makefile                # Build / test / deploy targets
```

---

## Running Locally

```bash
# Everything in one command
./run-local.sh

# Or step by step
docker compose -f deployments/docker/docker-compose.infra.yml up -d
bash scripts/migrate.sh
go run ./cmd/gateway        # port 8080
go run ./cmd/chat-service   # port 8081
go run ./cmd/presence-service # port 8082
go run ./cmd/push-service   # port 8083
```

Required env vars for the gateway (others inherit sensible defaults):

```bash
ENVIRONMENT=dev
JWT_SECRET=local-dev-secret
INTERNAL_AUTH_TOKEN=local-dev-internal-token-do-not-use-in-production
NATS_URLS=nats://localhost:4222
REDIS_ADDRS=localhost:6379
SCYLLA_HOSTS=localhost:9042
SCYLLA_KEYSPACE=megachat
OTEL_ENDPOINT=localhost:4317
```

---

## Key Abstractions to Know

- **`internal/gateway/ws.Hub`** — 256-shard connection store; `BroadcastToRoom` uses read locks only for zero-contention fan-out.
- **`internal/common/httpx.Doer`** — resilient HTTP client with per-attempt timeout, retry with jitter, and per-dependency circuit breaker.
- **`internal/common/intauth`** — shared-secret middleware protecting all `/presence/*` and `/push/*` internal endpoints.
- **`internal/presence/service`** — LWW (last-write-wins) store with CRDT merge for concurrent device updates; eviction via heartbeat TTL.
- **`internal/push/service`** — tiered delivery: direct (< 100 recipients), batched (100–10K), broadcast fan-out (> 10K / channels).

---

## Domain Model

The wire format is JSON over WebSocket (client↔gateway) and NATS (inter-service);
the HTTP contract is specified in [`docs/api/openapi.json`](api/openapi.json) and the
WebSocket protocol in [`docs/api/WEBSOCKET.md`](api/WEBSOCKET.md). Core concepts:

- Chat operations: send message, get history (cursor-based), create/join/leave room
- Presence operations: update presence, get presence, bulk presence
- Room types: `DIRECT` (1:1), `GROUP` (≤ 256 members), `CHANNEL` (unlimited, fan-out optimized)
- Presence statuses: `OFFLINE`, `ONLINE`, `AWAY`, `DND`, `TYPING`
- Delivery priorities: `NORMAL`, `HIGH` (@mentions / DMs), `URGENT` (system alerts)

---

## Capacity Targets

| Component       | Per-pod target                 | Fleet size (50M DAU) |
| --------------- | ------------------------------ | -------------------- |
| Gateway         | 100K concurrent WS connections | 50–80 pods           |
| Chat Service    | 50K msg/sec                    | 20–30 pods           |
| Presence (Rust) | 5M users tracked               | 10–15 pods           |
| Push (Rust)     | 100K deliveries/sec            | 30–50 pods           |
| ScyllaDB        | 200K writes/sec/node           | 12–18 nodes (RF=3)   |
| Redis           | 500K ops/sec                   | 18–24 shards         |
| NATS            | 1M msgs/sec                    | 5–7 nodes            |
