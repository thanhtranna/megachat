package repository

import (
	"context"
	"fmt"

	"github.com/gocql/gocql"
)

// The bounded roster is authoritative for group membership and its capacity.
// room_members/user_rooms remain secondary indexes, repaired by idempotent retries.
func (r *ScyllaRoomRepo) changeRoster(ctx context.Context, room *Room, user string, add bool) error {
	if room.Type != "group" {
		return nil
	}
	_, err := r.session.Query(`INSERT INTO room_rosters (room_id,members,version) VALUES (?,?,0) IF NOT EXISTS`, room.ID, room.MemberIDs).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 32; attempt++ {
		var members []string
		var version int64
		if err = r.session.Query(`SELECT members,version FROM room_rosters WHERE room_id=?`, room.ID).Consistency(gocql.Quorum).WithContext(ctx).Scan(&members, &version); err != nil {
			return err
		}
		current := *room
		current.MemberIDs = members
		if err = ValidateMemberChange(&current, user, add); err != nil {
			return err
		}
		next := make([]string, 0, len(members)+1)
		found := false
		for _, id := range members {
			if id == user {
				found = true
				if !add {
					continue
				}
			}
			next = append(next, id)
		}
		if add && !found {
			next = append(next, user)
		}
		if (add && found) || (!add && !found) {
			return nil
		}
		applied, e := r.session.Query(`UPDATE room_rosters SET members=?,version=? WHERE room_id=? IF version=?`, next, version+1, room.ID, version).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{})
		if e != nil {
			return e
		}
		if applied {
			return nil
		}
	}
	return fmt.Errorf("membership contention; retry")
}
