# Architecture Decision Records

## ADR-001: NATS JetStream over Kafka

**Status**: Accepted

**Context**: We need a message bus that handles 500K+ msg/sec with ordered delivery per room,
at-least-once semantics, and horizontal scaling.

**Decision**: NATS JetStream

**Rationale**:

- **Lower operational complexity** than Kafka (no ZooKeeper/KRaft, simpler deployment)
- **Subject-based routing** maps perfectly to `chat.room.{room_id}` — no need for manual partition assignment
- **Built-in key-value and object store** reduce external dependencies
- **Sub-millisecond latency** for publish (Kafka typically 2-5ms)
- **Pull consumers** with work-queue semantics provide natural load balancing
- JetStream R3 replication provides durability without external tools

**Trade-offs**:

- Kafka has better ecosystem for stream processing (Kafka Streams, ksqlDB)
- Kafka is more battle-tested at extreme scale (>1M msg/sec)
- If we need complex event processing later, may need to add Kafka alongside

---

## ADR-002: ScyllaDB over Cassandra/DynamoDB

**Status**: Accepted

**Context**: Message storage needs 200K+ writes/sec, time-ordered reads, TTL for message expiry,
and predictable low latency.

**Decision**: ScyllaDB

**Rationale**:

- **10x throughput** per node vs Cassandra (shard-per-core architecture)
- **Fewer nodes needed** = lower operational cost (6 ScyllaDB nodes ≈ 30+ Cassandra nodes)
- **Consistent sub-ms p99 latency** via bypass of JVM GC pauses
- **CQL compatible** — same data model, drivers, and tools as Cassandra
- **TimeWindowCompactionStrategy** is ideal for our message time-series pattern
- **Workload prioritization** separates read and write paths

**Trade-offs**:

- Smaller community than Cassandra
- DynamoDB would eliminate operational overhead entirely but costs more at this scale
- ScyllaDB requires more careful capacity planning (shard-per-core model)

---

## ADR-003: Rust for Presence and Push Services

**Status**: Accepted

**Context**: Presence tracking for 50M users and push fan-out to millions of connections
require extreme performance with minimal resource usage.

**Decision**: Rust (Tokio runtime) for presence and push services

**Rationale**:

- **Zero-cost abstractions** — no GC pauses during fan-out to 100K+ recipients
- **DashMap** provides concurrent HashMap with ~256 internal shards, perfect for presence
- **Memory efficiency** — no runtime overhead, predictable RSS growth (~200 bytes per user)
- **Tokio** provides high-performance async I/O with work-stealing scheduler
- Presence CRDT logic benefits from Rust's type system for correctness guarantees

**Trade-offs**:

- Smaller team pool with Rust expertise
- Slower development velocity than Go for initial implementation
- Two language toolchains to maintain (Go + Rust)

---

## ADR-004: Sharded WebSocket Hub

**Status**: Accepted

**Context**: Each gateway pod must handle 100K+ concurrent WebSocket connections with
room-based message broadcasting.

**Decision**: 256-shard concurrent HashMap with per-shard RWMutex

**Rationale**:

- **Lock contention** is the #1 performance killer at 100K connections
- 256 shards with FNV-1a hashing gives near-zero contention probability
- **RWMutex** allows concurrent reads (broadcast) while serializing writes (connect/disconnect)
- Broadcast uses read locks only — no blocking during message delivery
- **Non-blocking sends** with channel buffers prevent slow clients from blocking the hub

**Alternatives considered**:

- Single mutex: contention makes this unusable above 10K connections
- sync.Map: poor performance for mixed read/write workloads
- Lock-free structures: complexity not justified when sharded locks solve the problem

---

## ADR-005: ULID for Message IDs

**Status**: Accepted

**Context**: Message IDs must be globally unique, time-ordered, and suitable as
ScyllaDB clustering keys.

**Decision**: ULID (Universally Unique Lexicographically Sortable Identifier)

**Rationale**:

- **Lexicographic sorting = chronological order** — ScyllaDB can use ULID as clustering key for time-ordered scans
- **48-bit timestamp + 80-bit randomness** = unique even under high concurrency
- **No coordination needed** between pods (unlike Snowflake IDs)
- **Cursor-based pagination** works naturally: "give me messages where msg_id < {last_seen_ulid}"
- Compact string representation (26 chars vs UUID's 36)

---

## ADR-006: Fan-out Strategy Selection

**Status**: Accepted

**Context**: Message delivery must handle rooms from 2 members (DMs) to 100K+ members
(channels) efficiently.

**Decision**: Adaptive fan-out with three tiers

- **Direct** (≤50 members): Individual delivery per gateway
- **Batched** (50-10K members): Chunk recipients into batches of 50
- **Tiered** (>10K members): Publish to per-gateway sub-topics, let gateways self-serve

**Rationale**:

- Single strategy doesn't work across 4 orders of magnitude in room sizes
- Direct fan-out is optimal for small rooms (no batching overhead)
- Tiered fan-out avoids O(N) work in push service for mega-channels
- Strategy selection is O(1) — just check member count
