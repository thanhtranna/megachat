# Validation — November 12, 2026

- `go test ./... -race -count=1 -timeout 120s`: passed.
- `golangci-lint run ./... --max-same-issues=0 --max-issues-per-linter=0`: zero issues (local v2.12.0).
- `go test ./tests/integration/... -race -tags=integration -count=1 -timeout 180s -v`: passed against isolated NATS 2.10, Redis 7, and ScyllaDB 5.4 containers.
- Postman Core lifecycle: 14 requests, 14 assertions, zero failures against temporary gateway/chat-service processes. Cloud result reporting disabled.
- OpenAPI local references/path parameters and collection JSON: checked.
- Embedded browser JavaScript: `node --check` passed. Shell launchers: `bash -n` passed.
- Measured microbenchmarks: see [BENCHMARKS.md](BENCHMARKS.md).

Integration coverage includes account registration/login, room creation, WebSocket
send/receive, retry identity, consumer restart, offline catch-up, concurrent
monotonic receipts, room authorization, refresh rotation and reuse detection,
logout, migration reruns, and poison-message archival.

Not verified here: production deployment, Kubernetes failover, end-to-end load
capacity, browser interaction testing, Rust runtime parity, media Postman folder,
or external Alertmanager notification routing. The default Go build path was
validated; no production infrastructure was changed.

## Storage, backpressure, and fault-testing additions

- Final Go race suite passed; lint reported zero issues.
- Full `MEGACHAT_CHAOS=1` integration suite passed against the isolated stack.
- Tested actual gateway process kill/restart with an unread ACK, Redis pause,
  Scylla timeout, broker backlog admission, and capacity rejection without eviction.
- Verified month pagination, out-of-order creation IDs with commit-order sync,
  journal segment boundaries, explicit retention gaps, and recovery after each
  partial-commit phase.
- All five bounded fuzz campaigns passed: access tokens, WebSocket payloads,
  cursor parsing, ULID buckets, and pagination merge invariants.
- `promtool check rules` passed: nine recording/alert rules.
- Updated Postman lifecycle passed all 14 requests/assertions, including checkpoint.
- Explicit QUORUM/SERIAL commit and receipt settings passed targeted storage/backpressure tests.

See [RELIABILITY.md](RELIABILITY.md) for client migration, retention, storage cost,
and per-room serialization tradeoffs. No fleet throughput or multi-node database
failover claim is implied by these checks.
