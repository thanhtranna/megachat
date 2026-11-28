# WebSocket protocol v1

Connect to `/ws` using `Authorization: Bearer <access_token>`, or the `token`
query parameter for browser clients. Avoid logging token query strings at proxies.
Sessions are checked at connection, before each client event, and every 30 seconds
while connected. Refresh through HTTP, then reconnect with the new access token.

Events are JSON objects `{ "type": "...", "payload": { ... } }`. A server frame
may contain several newline-delimited JSON objects. WebSocket event fields are additive. HTTP synchronization uses commit-sequence
cursors; the legacy `after_id` sync parameter is no longer accepted (`sync?after_id=` returns 400).

## Send and retry

```json
{
  "type": "send_message",
  "payload": {
    "msg_id": "unique-client-key",
    "room_id": "ROOM_ULID",
    "content": "hello",
    "type": "text"
  }
}
```

`msg_id` is a client-generated idempotency key, at most 128 bytes, scoped to the
sender and room. Generate once and retain it until the server acknowledges the
send. The key binds the entire payload including `type` and `reply_to`.
Reusing a key with a different payload returns `idempotency_conflict`.
Missing keys are supported for old clients but have no client-retry guarantee.
Mappings expire seven days after first reservation; do not retry an old send
past that window. Database unavailability fails keyed sends closed.

```json
{
  "type": "ack",
  "payload": {
    "client_msg_id": "unique-client-key",
    "message_id": "SERVER_ULID",
    "timestamp_ms": 1700000000000,
    "state": "accepted"
  }
}
```

An ACK confirms JetStream acceptance. It does not imply database persistence or
client receipt. A retry returns the original ID and timestamp. Ambiguous publish
failures retain the reservation. Broker deduplication handles concurrent publish
attempts within its configured window. Consumers and clients must still tolerate
at-least-once redelivery and deduplicate using the server message ID.

## Receive, synchronize, acknowledge

```json
{
  "type": "message",
  "payload": {
    "msg_id": "SERVER_ULID",
    "room_id": "ROOM_ULID",
    "sender_id": "USER_ULID",
    "content": "hello",
    "type": "text",
    "timestamp_ms": 1700000000000
  }
}
```

Catch up with `GET /api/v1/rooms/{roomID}/sync?cursor=...&limit=100`.
`next_cursor` is an exclusive per-room committed sequence encoded as a decimal
string. Follow it while `has_more` is true; never advance it using a live event.
Messages include `sequence` and `persisted_at_ms`. Late persistence cannot be
skipped just because a ULID sorts before a previously displayed message.

On first connection (or HTTP 410 for expired journal history), capture
`GET /api/v1/rooms/{roomID}/checkpoint`, load history, then sync from that checkpoint.
Merge live and fetched messages by `msg_id`. The legacy `after_id` sync cursor has
been removed (`sync?after_id=` returns 400); use `cursor`. See [reliability](../RELIABILITY.md).

Overload returns `error` with `code: overloaded` and `retry_after_ms: 1000`.
Retry with jitter and the same client key; do not generate a new message identity.

Only send a cumulative receipt after reconciling preceding messages:

```http
POST /api/v1/rooms/{roomID}/receipts
Content-Type: application/json

{"kind":"delivered","message_id":"SERVER_ULID"}
```

`read` additionally advances delivered. Receipts are monotonic across devices.
Fetch `/receipts` or `/messages/{messageID}/status` to observe state. A persisted
message returns `state: persisted` with `delivered_to` and `read_by` user IDs.
These APIs use polling, not receipt broadcasts. Receipt order uses committed sequences, so a newly committed older ULID does not
inherit an earlier read cursor. Receipts remain cumulative client claims, not
per-message proofs of human attention.

Unread counts exclude the current sender and scan at most 101 rows after the read
cursor. `unread_count_is_lower_bound` means more rows may exist. Unread counts are
derived from persisted messages, not mutable counters; system messages count.

## Other events

| Direction | Type                                                 | Payload                                  |
| --------- | ---------------------------------------------------- | ---------------------------------------- |
| Client    | `join_room`, `leave_room`                            | `room_id` (connection subscription only) |
| Client    | `typing`                                             | `room_id`, `active`                      |
| Client    | `ping`                                               | empty object                             |
| Server    | `pong`                                               | null                                     |
| Server    | `typing`, `presence`, `member_joined`, `member_left` | room/user presence information           |
| Server    | `error`                                              | `code`, `message`                        |

Room membership is managed through authenticated HTTP owner endpoints. Subscribe,
send, typing, history, sync, and receipts enforce room access. Frame limit: 64 KiB.
