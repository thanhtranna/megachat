CREATE TABLE IF NOT EXISTS message_identity (
 sender_id text, room_id text, client_id text,
 msg_id text, timestamp_ms bigint, fingerprint text, accepted boolean,
 PRIMARY KEY ((sender_id, room_id, client_id))
) WITH default_time_to_live = 604800;
