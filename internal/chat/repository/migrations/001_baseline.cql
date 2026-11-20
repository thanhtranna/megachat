CREATE TABLE IF NOT EXISTS messages (
		room_id      text,
		msg_id       text,
		sender_id    text,
		msg_type     text,
		content      text,
		timestamp_ms bigint,
		reply_to     text,
		metadata     map<text, text>,
		PRIMARY KEY (room_id, msg_id)
	) WITH CLUSTERING ORDER BY (msg_id DESC)
	  AND compaction = {
	      'class': 'TimeWindowCompactionStrategy',
	      'compaction_window_unit': 'DAYS',
	      'compaction_window_size': 8
	  }
	  AND default_time_to_live = 31536000;

CREATE TABLE IF NOT EXISTS rooms (
		room_id    text PRIMARY KEY,
		name       text,
		room_type  text,
		created_by text,
		created_at bigint
	);

CREATE TABLE IF NOT EXISTS room_members (
		room_id   text,
		user_id   text,
		joined_at bigint,
		role      text,
		PRIMARY KEY (room_id, user_id)
	);

CREATE TABLE IF NOT EXISTS user_rooms (
		user_id       text,
		room_id       text,
		last_read_id  text,
		unread_count  int,
		PRIMARY KEY (user_id, room_id)
	);

CREATE TABLE IF NOT EXISTS users (
		user_id text PRIMARY KEY,
		username text,
		display_name text,
		password_hash text,
		created_at bigint,
		last_seen_ms bigint,
		settings map<text, text>
	);

CREATE TABLE IF NOT EXISTS users_by_username (
		username text PRIMARY KEY,
		user_id  text
	);
