# Operations and recovery

The default service images are Go. Rust presence/push remain experimental and do
not implement the same complete delivery contract; do not run a second consumer
implementation against the production durable names.

## Secrets and environment (fail-closed)

`ENVIRONMENT` selects how strictly secrets are enforced. Only `dev`,
`development`, `local`, and `test` are development; **any other or unrecognized
value (including a typo or an unset variable) is treated as production** and the
service refuses to boot unless both of the following hold:

- `JWT_SECRET` is set, is not the built-in default, and is at least 32 bytes.
- `INTERNAL_AUTH_TOKEN` is set and is at least 32 bytes.

A violation exits at startup with `invalid configuration` naming the offending
variable. The dev-only token endpoint (`GET /api/v1/token`) and the `/proxy/*`
service proxies are registered **only** when `ENVIRONMENT` is a development
value, so a non-dev deploy never exposes them. Generate secrets with
`openssl rand -base64 48` and supply them via the `megachat-secrets` Kubernetes
Secret (or your secret manager); never commit real secrets.

## Migrations

Run `go run ./cmd/migrate` before deploying services. `scripts/migrate.sh` and the
local launcher invoke this same runner. Chat-service also runs it at startup.
Set `SCYLLA_HOSTS` and `SCYLLA_KEYSPACE` as appropriate. Provision production
keyspaces with the desired replication policy first: automatic keyspace creation
uses replication factor 1 for development and does not alter existing keyspaces.

Versioned CQL lives in `internal/chat/repository/migrations`. The runner records
checksums in `schema_migrations`, refuses modified applied files, and serializes
runners with a five-minute lease. Migration execution is bounded to four minutes.
Statements must be independently restart-safe: CQL DDL is not transactional.
Add a new numbered migration; never edit an applied one.

The old shell script could create `rooms` with user columns and `user_rooms` with
a counter instead of an integer. Startup now detects those incompatible columns.
Export and validate existing data, migrate to a correctly shaped replacement
keyspace, then switch configuration. There is no automatic destructive repair.

The `room_receipts_v2` table is authoritative for new receipt APIs; legacy
`user_rooms.last_read_id/unread_count` fields are not updated by these APIs.

Migration 004 introduces monthly message buckets, commit journals, and sequence-based receipts.
Read [RELIABILITY.md](RELIABILITY.md) before upgrading clients; synchronization
uses decimal sequence cursors. The legacy `after_id` sync parameter is no longer
accepted — `GET /rooms/{roomID}/sync?after_id=...` returns 400; use `cursor`.

## Sessions

Redis is required by gateway and chat-service for access-token session validation.
Use persistent, non-evicting session storage in production; the development cache
configuration may evict sessions and force users to sign in again. Redis failure
fails authentication closed. Losing Redis data invalidates sessions rather than
resurrecting revoked tokens. Existing JWTs without session IDs require a new login.

Refresh tokens rotate once. Serialize refresh calls per device; replaying any
previous refresh token revokes that device session. A lost rotation response
requires signing in again. Session expiry is fixed at login, even if later JWT
expiry timestamps extend beyond it. A user may have up to 100 active sessions.
Logout revokes HTTP access immediately; idle WebSockets close within 30 seconds,
and every client write checks the session. In-flight work may complete.

## Dead letters

CHAT and PUSH are file-backed streams with 24-hour retention. On an existing
installation with a memory-backed PUSH stream, stop new sends, drain outstanding
push deliveries, back up the stream if required, and recreate PUSH as file-backed
before restarting. NATS does not permit changing a stream's storage type in place;
the application will fail startup rather than delete existing data automatically. DEAD_LETTERS retains
failures for 30 days. Consumer `MaxDeliver=-1` is intentional: the application uses
`NATS_MAX_DELIVER` (default five) as the processing retry budget, but continues
retrying archival if the dead-letter stream is unavailable. The original delivery
is acknowledged only after archival succeeds. Monitor stream age/capacity: retention
limits still apply during prolonged outages. Invalid push envelopes archive on
the first attempt.

Inspect stream sequences with your NATS administration tools, then:

```sh
go run ./cmd/replay -sequence 123
# Fix the underlying failure and review the original subject/data before replay:
go run ./cmd/replay -sequence 123 -replay
```

The first command only prints the archive record; `data` is base64. The second
republishes the original bytes to the recorded chat/push subject and retains the
archive. Repeated replay commands deduplicate only within the configured NATS
window. Replay can produce repeated notifications; clients must deduplicate by
message ID. A malformed payload needs explicit repair, not repeated replay.

Prometheus rules in `deployments/docker/alerts.yml` alert on new dead letters and
archive errors. Both Compose monitoring configurations load them. For Kubernetes,
load the same rules into your Prometheus installation. Configure Alertmanager
routing separately to deliver notifications to your team's destination.

## Integration tests

```sh
make integration-up
make test-integration
make integration-down
```

Uses an isolated Compose project and ports 14222, 16379, 19042. The test creates a
unique keyspace and test user sessions, and uses CHAT/PUSH/DEAD_LETTERS streams on
the isolated broker. Never point it at a shared/production broker: those test
streams are deleted during cleanup. CI runs it before image builds.

The suite exercises real ScyllaDB LWTs, Redis session rotation/revocation, NATS
publication/consumption, HTTP registration and rooms, WebSocket delivery,
consumer restart, retries, catch-up, receipts, and archival. It uses in-process
Go HTTP servers; it is not a Kubernetes failover or full deployment load test.

## API tools

Import `docs/api/openapi.json` or `docs/api/megachat.postman_collection.json`.
With the local application running:

```sh
postman collection run docs/api/megachat.postman_collection.json -i 'Core lifecycle' --no-report-events
```

This creates an account and room. The Media folder requires a local `upload_file`
fixture and a current login (the core flow ends with logout). WebSocket behavior
is specified in `docs/api/WEBSOCKET.md` and tested by the Go integration suite.

## Room validation and membership

Room creation accepts one JSON object up to 64 KiB. Names are trimmed and must
contain 1–200 UTF-8 bytes. Member IDs are trimmed and deduplicated; the authenticated
creator is always included. IDs contain 1–128 ASCII letters, digits, underscores
or hyphens. Direct rooms require exactly two distinct members and have fixed
membership. Groups allow 256 members including the creator; channels are not
subject to that group limit. The creator cannot be removed.

Migration 005 adds the authoritative group roster with conditional versioned
updates, enforcing capacity even across concurrent service instances. Existing
rooms bootstrap their roster on the first membership change. Existing oversized
groups may remove members but cannot add new members until below capacity.
Secondary membership indexes remain separate writes; retry failed mutations to
repair them. Apply migrations before deploying this version, and upgrade all
chat writers together: older writers do not maintain the new roster.

## Authentication load limits

Registration and login share Redis counters across gateway instances. Defaults:
`AUTH_IP_LIMIT=60`, `AUTH_ACCOUNT_LIMIT=10`, `AUTH_RATE_WINDOW=1m`.
Attempts count whether authentication succeeds or fails. Account keys use hashed
usernames. IP keys use the configured trusted-proxy policy. Redis errors return
503; exhausted limits return 429, both with `Retry-After`.
`AUTH_BCRYPT_CONCURRENCY=8` bounds simultaneous password hashing/comparison per
gateway; saturation returns 503 immediately. Size this limit for the pod CPU.

## Distributed tracing

Set `OTEL_ENDPOINT` to an OTLP gRPC collector host and port to enable export;
unset/empty disables export. `OTEL_SAMPLE_RATE` controls root sampling (default
0.01); child spans follow their parent. All four Go services initialize and flush
tracing. The exporter uses plaintext gRPC, intended for a local or trusted-network
collector.

W3C trace context crosses HTTP requests and NATS headers through WebSocket send,
chat persistence, push dispatch, and gateway delivery. WebSocket messages inherit
the handshake trace context; each send has its own span. Request cancellation
does not terminate the connection's later message spans. Fanout completion means
broker/gateway dispatch, not confirmed client receipt. Credentials, query strings,
message content and baggage are not attached to spans. HTTP client spans measure
time to response headers. Offline replay starts a new trace.
