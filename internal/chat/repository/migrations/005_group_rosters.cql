CREATE TABLE IF NOT EXISTS room_rosters (
 room_id text PRIMARY KEY, members set<text>, version bigint
);
