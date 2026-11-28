# MegaChat — Real-time Messaging Platform

[![CI/CD](https://github.com/thanhtranna/megachat/actions/workflows/ci.yml/badge.svg)](https://github.com/thanhtranna/megachat/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/thanhtranna/megachat/branch/main/graph/badge.svg)](https://codecov.io/gh/thanhtranna/megachat)
[![Go Report Card](https://goreportcard.com/badge/github.com/thanhtranna/megachat)](https://goreportcard.com/report/github.com/thanhtranna/megachat)
[![Go Version](https://img.shields.io/github/go-mod/go-version/thanhtranna/megachat)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
![Rust](https://img.shields.io/badge/rust-presence%20%7C%20push-orange?logo=rust)
![Kubernetes](https://img.shields.io/badge/deploy-kubernetes-326ce5?logo=kubernetes&logoColor=white)

A real-time messaging prototype targeting **50 million DAU** and **500K RPS**. Capacity and latency figures below are design targets, not verified production results.

## Reliability and API additions

- Retry-safe WebSocket sends with seven-day client-key retention and explicit acceptance ACKs.
- Rotating refresh tokens, device sessions, logout, and revocation backed by Redis.
- Room catch-up, persistence status, monotonic delivered/read receipts, and bounded unread counts.
- Versioned, checksummed CQL migrations and durable dead-letter archival/replay.
- Real NATS/Redis/ScyllaDB integration tests in CI; default images use Go consumers.

Read the [HTTP OpenAPI contract](docs/api/openapi.json), [WebSocket protocol](docs/api/WEBSOCKET.md),
[Postman collection](docs/api/megachat.postman_collection.json), [operations guide](docs/OPERATIONS.md),
and [measured benchmark report](docs/BENCHMARKS.md).

```sh
make integration-up
make test-integration
make integration-down
```

Existing sessions require a new login after upgrading. Apply migrations before
starting services. Read the operations guide for legacy schema checks and stream
retention/receipt limitations.

## Storage and reliability techniques

New writes use monthly ScyllaDB partitions and a recoverable per-room commit journal.
Catch-up uses committed sequence cursors; gateway sends are bounded by in-flight
and consumer-backlog admission limits. Chaos tests, fuzz campaigns, and SLO
metrics/alerts cover these paths. See [RELIABILITY.md](docs/RELIABILITY.md) for
configuration, upgrade steps, cursor semantics, and throughput tradeoffs.

## Architecture Overview

```
Clients (WebSocket/QUIC)
        │
   ┌────▼────┐
   │  Edge   │  Envoy L7 — TLS, rate limit, routing
   └────┬────┘
   ┌────▼────┐
   │ Gateway │  Go — Auth, session, WS upgrade, fan-in
   └──┬──┬──┬┘
      │  │  │
┌─────▼┐┌▼───┐┌▼─────┐
│ Chat ││Pres││ Push │  Go + Rust microservices
└──┬───┘└─┬─-┘└──┬───┘
   └──┬───┴──────┘
 ┌────▼──────────┐
 │ NATS JetStream│  Partitioned message bus
 └──┬────┬────┬──┘
    ▼    ▼    ▼
ScyllaDB Redis  S3    Persistent storage layer
```

## Tech Stack

| Layer             | Technology                           | Why                                                     |
| ----------------- | ------------------------------------ | ------------------------------------------------------- |
| **Gateway**       | Go 1.25+                             | High-concurrency, goroutine-per-connection, low latency |
| **Chat Service**  | Go 1.25+                             | Message routing, room management, history               |
| **Presence**      | Rust (Tokio)                         | Sub-ms online/typing tracking, CRDT-based               |
| **Push**          | Rust (Tokio)                         | Fan-out to millions of connections, zero-copy           |
| **Message Bus**   | NATS JetStream                       | Ordered delivery, at-least-once, partitioned by room_id |
| **Message Store** | ScyllaDB                             | Time-series messages, 1M+ writes/sec per node           |
| **Cache/Session** | Redis Cluster                        | Sessions, presence bitmap, message cache                |
| **Object Store**  | S3/MinIO                             | Media, attachments, avatars                             |
| **Orchestration** | Kubernetes                           | Auto-scaling, rolling deploys, health checks            |
| **Observability** | Prometheus + Grafana + Jaeger + OTel | Metrics, tracing, alerting                              |

## Design Decisions for 500K RPS

### 1. Connection Management

- **1M+ concurrent WebSocket connections per gateway pod** via epoll/io_uring
- Connection pooling with consistent hashing to minimize cross-pod traffic
- QUIC fallback for mobile clients with poor connectivity

### 2. Message Flow (Hot Path < 5ms p99)

1. Client sends message via WebSocket
2. Gateway authenticates, validates, assigns `msg_id` (ULID)
3. Gateway publishes to NATS JetStream (partitioned by `room_id`)
4. Chat service consumes, persists to ScyllaDB, updates Redis cache
5. Push service fans out to all room members' gateway connections
6. Gateway delivers to connected clients via WebSocket

### 3. Presence (Sub-millisecond)

- Rust service with in-memory CRDT for online/typing status
- Redis bitmap for persistent presence (1 bit per user = ~6MB for 50M users)
- Heartbeat via lightweight UDP, not WebSocket pings

### 4. Data Partitioning

- ScyllaDB: partition key = `room_id`, clustering key = `msg_id` (time-ordered)
- NATS: subject per room `chat.room.{room_id}`
- Redis: hash slots aligned with room_id ranges

### 5. Resilience Between Services

- Internal HTTP endpoints (`/presence/*`, `/push/*`, `/internal/rooms/*/members/*`) require a shared-secret header `X-Internal-Token` when `INTERNAL_AUTH_TOKEN` is set. Constant-time comparison; empty token acts as pass-through for dev.
- Gateway → chat / presence HTTP calls go through a resilient client ([`internal/common/httpx`](internal/common/httpx/doer.go)) with:
  - Per-attempt timeout (500ms default), bounded retries with decorrelated jitter backoff
  - Retry only on 5xx / 429; 4xx passes through immediately
  - Per-dependency `sony/gobreaker` circuit breaker — opens after N consecutive failures so a flapping backend can't stall WS handlers

### 6. Scaling Strategy

| Component    | Scaling Model                           | Target per Pod      |
| ------------ | --------------------------------------- | ------------------- |
| Gateway      | Horizontal (HPA on connections)         | 100K connections    |
| Chat Service | Horizontal (HPA on CPU)                 | 50K msg/sec         |
| Presence     | Horizontal (partition by user_id range) | 5M users            |
| Push         | Horizontal (HPA on fanout queue depth)  | 100K deliveries/sec |
| ScyllaDB     | Add nodes (vnodes auto-rebalance)       | 200K writes/sec     |
| Redis        | Cluster mode, add shards                | 500K ops/sec        |
| NATS         | Clustered, add routes                   | 1M msgs/sec         |

## Prerequisites

| Tool           | Version | Required                | Install                                          |
| -------------- | ------- | ----------------------- | ------------------------------------------------ |
| Docker Desktop | 24+     | Yes                     | https://docs.docker.com/get-docker/              |
| Go             | 1.25+   | Yes                     | https://go.dev/dl/                               |
| Rust           | 1.77+   | Optional                | https://rustup.rs/                               |
| k6             | 0.49+   | Optional (load testing) | https://k6.io/docs/getting-started/installation/ |
| wscat          | any     | Optional (WS testing)   | `npm install -g wscat`                           |

## Run Locally (One Command)

```bash
./run-local.sh
```

This single command will:

1. Start infrastructure (NATS, ScyllaDB, Redis, MinIO, Grafana, Jaeger) via Docker
2. Wait for all services to be healthy
3. Run ScyllaDB schema migrations
4. Build and start all 4 Go services natively
5. Use the Go presence and push services; Rust alternatives are experimental

When you see `MegaChat is running!`, everything is ready.

### Other commands

```bash
./run-local.sh infra    # Start only infrastructure (run services manually)
./run-local.sh status   # Show what's running
./run-local.sh stop     # Stop everything
```

## Run Locally (Step by Step)

If you prefer to start things manually or debug individual services:

### Step 1: Start infrastructure

```bash
docker compose -f deployments/docker/docker-compose.infra.yml up -d
```

Wait for health checks (~30s, ScyllaDB may take up to 60s):

```bash
# Check all containers are healthy
docker compose -f deployments/docker/docker-compose.infra.yml ps
```

### Step 2: Run database migrations

```bash
SCYLLA_HOSTS=localhost:9042 SCYLLA_KEYSPACE=megachat go run ./cmd/migrate
```

This applies the versioned schema shared by the application and local launcher.
See [migration and upgrade instructions](docs/OPERATIONS.md#migrations) for existing installations.

### Step 3: Start Go services (each in a separate terminal)

Run the shared `export` command below in **every terminal** before starting a service,
so gateway and chat-service use the same JWT and internal secrets.

```bash
# Terminal 1 — Gateway (WebSocket + HTTP)
export ENVIRONMENT=dev LOG_LEVEL=debug NATS_URLS=nats://localhost:4222 \
  REDIS_ADDRS=localhost:6379 SCYLLA_HOSTS=localhost:9042 SCYLLA_KEYSPACE=megachat \
  JWT_SECRET=local-dev-secret OTEL_ENDPOINT=localhost:4317 \
  INTERNAL_AUTH_TOKEN=local-dev-internal-token-do-not-use-in-production
SERVICE_NAME=gateway HTTP_PORT=8080 METRICS_PORT=9091 \
  GW_MAX_CONNECTIONS=10000 GW_RATE_LIMIT_RPS=1000 \
  go run ./cmd/gateway

# Terminal 2 — Chat Service
SERVICE_NAME=chat-service HTTP_PORT=8081 METRICS_PORT=9191 \
  go run ./cmd/chat-service

# Terminal 3 — Presence Service
SERVICE_NAME=presence-service HTTP_PORT=8082 METRICS_PORT=9291 \
  go run ./cmd/presence-service

# Terminal 4 — Push Service
SERVICE_NAME=push-service HTTP_PORT=8083 METRICS_PORT=9391 PUSH_WORKERS=8 \
  go run ./cmd/push-service
```

### Step 4 (Optional): Experiment with Rust services

Use a separate development NATS instance for these alternatives. They are not
compatible replacements for the default Go delivery consumers.

```bash
# Terminal 5 — Rust Presence Engine
cd rust-services/presence
RUST_LOG=presence_service=debug HTTP_PORT=8182 SERVER_ID=presence-local-0 cargo run

# Terminal 6 — Rust Push Engine
cd rust-services/push
RUST_LOG=push_service=debug HTTP_PORT=8183 PUSH_WORKERS=16 cargo run
```

## Test It

### Health checks

```bash
# Gateway
curl http://localhost:8080/health
# → {"status":"ok","connections":0}

# Chat Service
curl http://localhost:8081/health
# → {"status":"ok","service":"chat-service"}

# Presence Service
curl http://localhost:8082/health
# → {"status":"ok","service":"presence-service","online":0,"tracked":0}

# Push Service
curl http://localhost:8083/health
# → {"status":"ok","service":"push-service","delivered":0,"in_flight":0}
```

### Test Presence API

> All `/presence/*` endpoints require `X-Internal-Token: $INTERNAL_AUTH_TOKEN` when the token is set on the service. Set the header on every call below, or unset `INTERNAL_AUTH_TOKEN` when starting the service to run without auth. `/health` stays open either way.

```bash
# Set user online
curl -X POST http://localhost:8082/presence/update \
  -H "Content-Type: application/json" \
  -H "X-Internal-Token: $INTERNAL_AUTH_TOKEN" \
  -d '{"user_id":"user-1","device_id":"phone","status":"online"}'
# → {"applied":true}

# Check status
curl http://localhost:8082/presence/user-1
# → {"user_id":"user-1","status":"online"}

# Set typing
curl -X POST http://localhost:8082/presence/update \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user-1","device_id":"phone","status":"typing"}'

# Bulk lookup
curl -X POST http://localhost:8082/presence/bulk \
  -H "Content-Type: application/json" \
  -d '{"user_ids":["user-1","user-2","user-999"]}'
# → [{"user_id":"user-1","status":"typing"},{"user_id":"user-2","status":"offline"},...]

# Stats
curl http://localhost:8082/presence/stats
# → {"total_tracked":1,"online_count":1,"total_updates":2,...}
```

### Test Push API

```bash
# Submit push delivery
curl -X POST http://localhost:8083/push/deliver \
  -H "Content-Type: application/json" \
  -d '{
    "message_id":"msg-001",
    "room_id":"room-1",
    "sender_id":"user-1",
    "recipient_ids":["user-2","user-3","user-4"],
    "content":{"text":"Hello!"},
    "priority":"normal"
  }'
# → {"accepted":true}

# Check delivery stats
curl http://localhost:8083/push/stats
# → {"workers":8,"delivered":3,"failed":0,"in_flight":0,"queue_len":0,...}
```

### Test authenticated rooms and WebSockets

Use `http://localhost:8080/testui` to register, sign in, create rooms, and add members.
For command-line testing (requires `jq` and `wscat`):

```bash
AUTH=$(curl --fail -sS http://localhost:8080/api/v1/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"example-password"}')
TOKEN=$(printf '%s' "$AUTH" | jq -r .access_token)
ROOM_ID=$(curl --fail -sS http://localhost:8080/api/v1/rooms \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"general","member_ids":[]}' | jq -r .room_id)

curl --fail -sS "http://localhost:8080/api/v1/rooms/$ROOM_ID/messages?limit=100" \
  -H "Authorization: Bearer $TOKEN"
wscat -c "ws://localhost:8080/ws?token=$TOKEN"
```

Send the following events, substituting the returned `ROOM_ID`:

```json
{"type":"join_room","payload":{"room_id":"ROOM_ID"}}
{"type":"send_message","payload":{"room_id":"ROOM_ID","content":"Hello!","type":"text"}}
```

Register a second user and use the room owner's access token to add that user's ID:

```bash
curl --fail -X POST "http://localhost:8080/api/v1/rooms/$ROOM_ID/members/$SECOND_USER_ID" \
  -H "Authorization: Bearer $TOKEN"
```

Connect the second user using their own access token, then subscribe to the room.
WebSocket `join_room`/`leave_room` only change subscriptions; they do not grant or
remove durable membership. Sending, typing, room lookup, and history require
membership. Only the creator can add or remove members through HTTP. Room creation
always uses the authenticated caller as the creator, ignoring `created_by` input.

### Authentication and attachment compatibility

- Access JWTs require the `megachat` issuer, `access` subject, expiration, and user ID.
  Previously issued tokens without that subject require signing in again. Refresh
  tokens cannot be used for API or WebSocket access; refresh rotation/revocation
  remains future work.
- Gateway and chat-service must share `JWT_SECRET` and `INTERNAL_AUTH_TOKEN`.
  Internal membership checks use `GET /internal/rooms/{roomID}/members/{userID}`;
  public room endpoints use bearer access tokens, not the internal token.
- Upload with `POST /api/v1/upload?room_id=ROOM_ID`, a bearer access token, and the
  multipart `file` field. Downloads also require a bearer access token and current
  membership in the attachment's room. Browser clients must fetch with that header.
  Older objects without room metadata are denied until migrated. Responses disable
  shared caching and download as attachments. The 50 MB upload limit remains;
  per-user storage quotas are not yet implemented.
- History reads use ScyllaDB, including the extra row needed for `has_more`.
  Redis still caches individual message lookups; incomplete room caches are not
  used for pagination.
- Room lookup and push publication failures return errors so the chat consumer
  retries. Push publication supplies a stable JetStream deduplication ID; this is
  bounded by the stream's deduplication window, not an end-to-end exactly-once guarantee.
- Concurrent username registration uses a conditional ScyllaDB reservation. An
  ambiguous reservation timeout keeps the account record to avoid a dangling mapping;
  reconciliation of unused records remains an operational task.

### Benchmarks

Go micro-benchmarks cover every hot-path component. Run with:

```bash
# All services
go test -bench=. -benchmem ./internal/...

# Single service
go test -bench=. -benchmem ./internal/gateway/ws/...
go test -bench=. -benchmem ./internal/gateway/middleware/...
go test -bench=. -benchmem ./internal/presence/service/...
go test -bench=. -benchmem ./internal/chat/service/...
go test -bench=. -benchmem ./internal/push/service/...
go test -bench=. -benchmem ./internal/common/auth/...

# Compare before/after a change (requires benchstat: go install golang.org/x/perf/cmd/benchstat@latest)
go test -bench=BenchmarkHubBroadcastToRoom -benchmem -count=5 ./internal/gateway/ws/... | tee new.txt
benchstat old.txt new.txt
```

Key benchmarks and their performance targets:

| Benchmark                         | Target                                         |
| --------------------------------- | ---------------------------------------------- |
| `BenchmarkHubBroadcastToRoom_*`   | Fan-out to 10/100/1000 members                 |
| `BenchmarkProcessIncomingMessage` | <5ms p99 (chat hot path)                       |
| `BenchmarkGetBulkStatus_*`        | <1ms for 1000-user bulk presence lookup        |
| `BenchmarkDeliver_*`              | <2ms per delivery task (direct/batched/tiered) |
| `BenchmarkValidateToken`          | JWT validation on every WS message             |
| `BenchmarkRateLimiterAllow_*`     | Per-IP token bucket at 500K RPS                |

### Load Testing (k6)

Set `JWT_TOKEN` to an access token and `ROOM_IDS` to comma-separated existing room
IDs whose membership includes that user. The script rejects missing configuration.
`cmd/wsbench` message workloads likewise require `-room-ids` and membership for
`bench_00000000`, `bench_00000001`, etc.; connection-only mode needs no rooms.
The Make targets use the dev identity `loadtest-user`; provision its memberships
first and pass `ROOM_IDS=...` to Make. CI uses `STAGING_LOAD_TEST_TOKEN` and
`STAGING_LOAD_TEST_ROOM_IDS` secrets. A single shared token measures connection and
send behavior; separate recipient identities are needed to validate fan-out latency.

```bash
# Quick smoke test (100 VUs, 2 min)
k6 run --vus 100 --duration 2m tests/load/chat_load_test.js

# Full load test (5000 VUs, 10 min)
k6 run --vus 5000 --duration 10m tests/load/chat_load_test.js

# Custom target
BASE_URL=ws://localhost:8080 k6 run --vus 500 --duration 5m tests/load/chat_load_test.js
```

## Dashboard URLs

| Service          | URL                                              | Credentials            |
| ---------------- | ------------------------------------------------ | ---------------------- |
| **Envoy edge**   | [http://localhost:80](http://localhost:80)       | —                      |
| Envoy admin      | [http://localhost:9901](http://localhost:9901)   | —                      |
| Grafana          | [http://localhost:3000](http://localhost:3000)   | admin / admin          |
| Jaeger (tracing) | [http://localhost:16686](http://localhost:16686) | —                      |
| Prometheus       | [http://localhost:9090](http://localhost:9090)   | —                      |
| NATS Monitor     | [http://localhost:8222](http://localhost:8222)   | —                      |
| MinIO Console    | [http://localhost:9001](http://localhost:9001)   | megachat / megachat123 |

Import `deployments/docker/grafana/dashboards/megachat.json` into Grafana to see the MegaChat production overview dashboard.

## Useful Make Targets

```bash
make build-all          # Build Go + Rust binaries
make docker-build       # Build all Docker images
make test               # Run Go unit tests with race detector
make bench              # Run Go benchmarks across all internal packages
make lint               # Run golangci-lint + cargo clippy
make load-test          # Quick k6 load test
make load-test-full     # Full-scale k6 load test
make migrate            # Run ScyllaDB migrations
make dev-up             # Start full stack via Docker Compose (all services containerized)
make dev-down           # Stop full stack and remove volumes
make deploy-staging     # Deploy to K8s staging
make deploy-production  # Deploy to K8s production (with confirmation)
make clean              # Remove build artifacts
```

## Project Structure

```
megachat/
├── cmd/                          # Go service entry points
│   ├── gateway/main.go           # API gateway + WebSocket server
│   ├── chat-service/main.go      # Message persistence + routing
│   ├── presence-service/main.go  # Presence coordinator
│   └── push-service/main.go      # Fan-out delivery engine
├── internal/                     # Go internal packages
│   ├── gateway/
│   │   ├── handler/              # WebSocket handler, message routing
│   │   ├── middleware/           # Rate limiter
│   │   └── ws/                   # Sharded connection hub (100K+ conns)
│   ├── chat/
│   │   ├── handler/              # Chat HTTP handlers
│   │   ├── service/              # Business logic, message processing
│   │   └── repository/           # ScyllaDB persistence + Redis cache
│   ├── presence/
│   │   ├── handler/              # Presence HTTP endpoints
│   │   └── service/              # LWW presence store, eviction, CRDT
│   ├── push/
│   │   ├── handler/              # Push HTTP endpoints
│   │   └── service/              # Fan-out engine (direct/batched/tiered)
│   └── common/
│       ├── auth/                 # JWT token generation + validation
│       ├── config/               # Environment-based configuration
│       ├── httpx/                # Resilient HTTP Doer (retry + circuit breaker)
│       ├── intauth/              # Shared-secret middleware for internal endpoints
│       ├── logger/               # Structured logging (zerolog)
│       ├── metrics/              # Prometheus metrics definitions
│       └── tracing/              # OpenTelemetry setup
├── rust-services/                # High-performance Rust services
│   ├── presence/                 # CRDT presence engine (DashMap)
│   └── push/                     # Fan-out push engine (Tokio workers)
├── deployments/
│   ├── docker/                   # Dockerfiles + Compose files
│   ├── k8s/                      # Kubernetes manifests (Kustomize)
│   │   ├── base/                 # Base manifests (all services + infra)
│   │   └── overlays/             # staging / production overrides
│   └── helm/                     # Helm chart (placeholder)
├── configs/                      # Envoy, Grafana dashboard, etc.
├── scripts/                      # Migration + NATS setup scripts
├── tests/load/                   # k6 load test scripts
├── docs/                         # Architecture Decision Records
├── run-local.sh                  # One-command local dev runner
└── Makefile                      # Build, test, deploy targets
```

## Capacity Planning

For 50M DAU / 500K RPS:

| Resource             | Estimate               |
| -------------------- | ---------------------- |
| Gateway pods         | 50-80 (100K conn each) |
| Chat service pods    | 20-30                  |
| Presence pods (Rust) | 10-15                  |
| Push pods (Rust)     | 30-50                  |
| ScyllaDB nodes       | 12-18 (RF=3)           |
| Redis cluster nodes  | 18-24 shards           |
| NATS cluster         | 5-7 nodes              |

## Troubleshooting

**NATS fails with `flag provided but not defined: -max_mem_store`:**
`nats-server` 2.10 does not accept `--max_mem_store` / `--max_file_store` as CLI flags — JetStream storage limits must be set via a config file. Both compose files have already been fixed to remove these flags. If you hit this on a custom command line, drop those two flags; NATS defaults are sufficient for local development.

**ScyllaDB won't start / migration fails:**
ScyllaDB takes 30-60s to initialize. Wait and retry:

```bash
docker compose -f deployments/docker/docker-compose.infra.yml logs scylladb
```

**Port already in use:**
Check what's using the port and kill it:

```bash
lsof -i :8080  # or :8081, :8082, :8083
```

**Go module errors:**
Run `go mod tidy` to fetch dependencies. Note: in the boilerplate, external packages are referenced but `go.sum` is not committed. On first run, Go will download them automatically.

**WebSocket connection rejected:**
The gateway validates JWT tokens. Sign in to obtain a fresh access token; refresh tokens and placeholder strings are rejected.

**Docker containers not healthy:**

```bash
docker compose -f deployments/docker/docker-compose.infra.yml ps
docker compose -f deployments/docker/docker-compose.infra.yml restart <service>
```

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for how to
build, test, and submit changes, and please follow
[Conventional Commits](https://www.conventionalcommits.org/).

## Security

Found a vulnerability? Please report it privately — see
[SECURITY.md](SECURITY.md). Do not open a public issue.

## License

Licensed under the [MIT License](LICENSE).
