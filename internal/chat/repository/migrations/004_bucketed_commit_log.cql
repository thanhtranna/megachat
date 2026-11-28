CREATE TABLE IF NOT EXISTS messages_v2 (
 room_id text, bucket text, msg_id text, body text,
 PRIMARY KEY ((room_id,bucket),msg_id)
) WITH CLUSTERING ORDER BY (msg_id DESC) AND default_time_to_live=31536000;
CREATE TABLE IF NOT EXISTS message_buckets (
 room_id text, bucket text, PRIMARY KEY (room_id,bucket)
) WITH default_time_to_live=31536000;
CREATE TABLE IF NOT EXISTS room_commits (
 room_id text PRIMARY KEY, committed bigint, pending text
);
CREATE TABLE IF NOT EXISTS room_commit_log (
 room_id text, segment bigint, sequence bigint, body text,
 PRIMARY KEY ((room_id,segment),sequence)
) WITH default_time_to_live=31536000;
CREATE TABLE IF NOT EXISTS room_receipts_v2 (
 room_id text, user_id text, delivered_seq bigint, read_seq bigint,
 delivered_id text, read_id text, PRIMARY KEY (room_id,user_id)
);
