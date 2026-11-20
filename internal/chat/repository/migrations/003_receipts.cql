CREATE TABLE IF NOT EXISTS room_receipts (
 room_id text, user_id text, delivered_id text, read_id text,
 PRIMARY KEY (room_id,user_id)
);
