# Storage, flow control, and reliability objectives

## Bucketed history and a committed cursor

Migration `004_bucketed_commit_log.cql` adds monthly message partitions keyed by
`(room_id, UTC month of message ULID)`. The gateway still assigns server IDs.
History merges pages across month boundaries and deduplicates IDs. A small
per-room month index locates partitions. New writes no longer grow the legacy
unbucketed `messages` partition. Legacy rows remain readable during their existing
retention period; no destructive rewrite is performed. A very busy month's
partition can still be large: measure sizes before choosing a finer bucket/shard.

The message body is duplicated in history and the commit journal, so budget roughly
twice the payload storage before replication and metadata overhead.

A second index, `room_commit_log`, stores at most 10,000 sequence positions per
partition. A durable `room_commits` head holds a pending payload and the last
committed sequence. A writer uses a conditional update to reserve the next
sequence, writes the bucketed message and journal, then conditionally advances
the head. Reads expose only entries at or below that head. Any subsequent writer
can complete a pending reservation after a crash. Ambiguous failures retry using
the same message ID; helpers write identical payloads. Quorum reads/writes protect
visibility across nodes. This is an application commit protocol, not a cross-table
Scylla transaction.

Commits serialize **within each room**, using multiple lightweight transactions.
Different rooms can progress independently. This improves ordering and recovery
but adds latency and constrains a single hot room's throughput. The previous
500K RPS goal is not a verified result for this implementation. A future scalable
sequencer would need to preserve these same recovery invariants.

New messages and journal payloads expire 365 days after their commit reservation.
The head never resets. A missing journal sequence returns HTTP 410 rather than
silently advancing over a retention gap. A pending reservation older than the
retention period requires operator repair; the service will not skip it silently.
Helpers may repeat writes after commit; message IDs and sequence assignments stay
stable. Existing rows enrolled by a receipt receive a new commit reservation and
retention period, so do not treat legacy receipt enrollment as retention-neutral.

### Client synchronization

1. Before loading a snapshot, request `GET /api/v1/rooms/{roomID}/checkpoint`.
2. Read history (including additional pages if the client needs them).
3. Request `/sync?cursor=<checkpoint>&limit=100`; merge by message ID.
4. Follow `next_cursor` until `has_more=false`. Persist that string cursor per room.
5. Continue using that cursor after reconnect. Never advance it from a live event.
6. On 410, repeat checkpoint + snapshot. An ahead/invalid cursor returns 400.

This captures commits racing with snapshot reads, including messages whose ULIDs
sort before messages already displayed. The legacy `after_id` sync cursor has
been removed: because commit order is not ULID order, resuming by `after_id`
silently skipped messages committed out of ULID order, so `sync?after_id=` now
returns 400. Clients must use `cursor`. The bundled test UI uses the new protocol.

Receipts now compare committed sequence positions, not ULID order. Read implies
delivered, and both are monotonic across devices. They represent cumulative client
acknowledgements, not proof that a human viewed every message. Only acknowledge a
position after reconciling its preceding range. Older receipt rows are preserved
but not automatically translated: clients should synchronize and issue a fresh
receipt after upgrading. Legacy messages have no sequence until explicitly
committed; initial snapshots include them. Unread counts cover the commit journal,
are capped at 101 scanned rows, and identify expired/incomplete state explicitly.

## Backpressure

| Control                  |                         Default | Scope                                                  |
| ------------------------ | ------------------------------: | ------------------------------------------------------ |
| `GW_MAX_INFLIGHT_SENDS`  |                             256 | Concurrent send operations per gateway                 |
| `GW_MAX_BACKLOG`         |                          10,000 | Sum of pending/unacknowledged CHAT and PUSH deliveries |
| `NATS_MAX_STREAM_BYTES`  |                           1 GiB | Each CHAT/PUSH stream                                  |
| Consumer `MaxAckPending` |                             128 | Each durable Go consumer                               |
| Pull batch               | 128 messages, 8 MiB fetch limit | Each consumer fetch                                    |
| Debug push queue         |                     1,024 tasks | Each Go push process                                   |
| Debug push HTTP body     |                           1 MiB | Each request                                           |

Gateway admission samples both durable consumers every second. Missing consumer
information, an unavailable broker, or a sample older than five seconds rejects
new sends. These gates bound admitted work; they are not a fleet-wide atomic
quota. Backlog can overshoot between samples and across gateway replicas.

An overloaded send returns a WebSocket error with `code: overloaded` and
`retry_after_ms: 1000`, before identity reservation/publication. Retry with jitter
and the **same client message key**. Stream capacity uses `DiscardNew`, so new
publishes fail instead of evicting already accepted messages when full. Existing
24-hour stream age limits still apply during long outages. The batch byte limit
limits each fetch, not all memory across workers; 128 buffered broker messages
remain bounded by the broker's maximum payload. Size fleet memory accordingly.

Both chat and push consumers must be running before a gateway admits sends.
Authenticated HTTP/history endpoints are unaffected by the send gate. The debug
push endpoint returns 503 with Retry-After when its queue is full; partial fan-out
may already have been queued, so recipients must still deduplicate.

## Service-level objectives

These are initial operating targets, not measured compliance claims:

| Indicator                                | Initial objective                            | Measurement caveat                                                             |
| ---------------------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------ |
| Persistence attempt success              | 99.9%                                        | Includes retry attempts; not a unique-message success ratio                    |
| Acceptance/creation to committed storage | 99% within 1 second                          | Timestamp precedes broker acceptance slightly; clocks must be synchronized     |
| Commit-cursor sync availability          | 99.9%                                        | Excludes invalid and expired cursors; only authorized handler requests         |
| Recipient acknowledgement latency        | Track p50/p95/p99 separately                 | Cumulative advancing receipts only; offline/non-acknowledging users are absent |
| Catch-up lag                             | Track remaining committed positions per page | Workload-dependent; not elapsed offline time                                   |

`megachat_receipt_progress_total{kind="delivered"}` measures client-reported
cumulative progress. `megachat_recipient_ack_seconds` measures its latency. Neither
is a count or fraction of unique messages reaching all intended recipients. Do not
use the legacy `megachat_messages_delivered_total` broker-dispatch counter as an
end-to-end delivery success metric.

Prometheus recording/alert rules and Grafana panels cover persistence, sync,
backlog, overload rejection, observed acknowledgements, and catch-up lag. The
persistence error alert triggers at 1% over five minutes (10x a 0.1% budget), with
a traffic floor. Tune windows after collecting production baselines. External
Alertmanager routing still requires your team's destination configuration.

## Fault and property tests

```sh
make integration-up
make test-chaos
make fuzz                 # five 5-second campaigns; FUZZ_TIME=30s for longer runs
make integration-down
```

Chaos tests refuse endpoint overrides. They pause only the named isolated Compose
Redis/Scylla containers and resume them on cleanup. They assert fail-closed auth,
accepted-message retention across a storage timeout, gateway SIGKILL with an unread
ACK, stable retries after process restart, and completion of commits interrupted
after reservation/message/log writes. Other tests exercise month and journal
segment boundaries, late older messages, concurrent retry identity, monotonic
receipts, overload bounds, and explicit retention gaps. CI runs the chaos suite
and bounded fuzz campaigns.

Deterministic partial-commit fixtures emulate crashes at exact storage boundaries;
the gateway test kills an actual subprocess. These tests are not multi-node Scylla
failover, partition-healing, or distributed linearizability certification.
