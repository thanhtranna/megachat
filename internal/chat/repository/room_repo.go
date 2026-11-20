package repository

import (
	"context"
	"time"

	"github.com/gocql/gocql"
)

// ScyllaRoomRepo implements RoomRepository using ScyllaDB.
type ScyllaRoomRepo struct {
	session *gocql.Session
}

func NewScyllaRoomRepo(session *gocql.Session) *ScyllaRoomRepo {
	return &ScyllaRoomRepo{session: session}
}

func (r *ScyllaRoomRepo) CreateRoom(ctx context.Context, room *Room) error {
	if err := r.session.Query(`
		INSERT INTO rooms (room_id, name, room_type, created_by, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		room.ID, room.Name, room.Type, room.CreatedBy, room.CreatedAt,
	).WithContext(ctx).Exec(); err != nil {
		return err
	}
	if room.Type == "group" {
		if _, err := r.session.Query(`INSERT INTO room_rosters (room_id,members,version) VALUES (?,?,0) IF NOT EXISTS`, room.ID, room.MemberIDs).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{}); err != nil {
			return err
		}
	}
	for _, memberID := range room.MemberIDs {
		if err := r.session.Query(`
			INSERT INTO room_members (room_id, user_id, joined_at, role)
			VALUES (?, ?, ?, ?)`,
			room.ID, memberID, room.CreatedAt, "member",
		).WithContext(ctx).Exec(); err != nil {
			return err
		}
		if err := r.session.Query(`
			INSERT INTO user_rooms (user_id, room_id, last_read_id, unread_count)
			VALUES (?, ?, ?, ?)`,
			memberID, room.ID, "", 0,
		).WithContext(ctx).Exec(); err != nil {
			return err
		}
	}
	return nil
}

func (r *ScyllaRoomRepo) GetRoom(ctx context.Context, roomID string) (*Room, error) {
	var (
		name      string
		roomType  string
		createdBy string
		createdAt int64
	)
	err := r.session.Query(`
		SELECT name, room_type, created_by, created_at
		FROM rooms WHERE room_id = ?`,
		roomID,
	).WithContext(ctx).Scan(&name, &roomType, &createdBy, &createdAt)
	if err == gocql.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	memberIDs, err := r.getRoomMembers(ctx, roomID)
	if err == nil && roomType == "group" {
		var roster []string
		rosterErr := r.session.Query(`SELECT members FROM room_rosters WHERE room_id=?`, roomID).Consistency(gocql.Quorum).WithContext(ctx).Scan(&roster)
		if rosterErr == nil {
			memberIDs = roster
		} else if rosterErr != gocql.ErrNotFound {
			return nil, rosterErr
		}
	}
	if err != nil {
		return nil, err
	}
	return &Room{
		ID:        roomID,
		Name:      name,
		Type:      roomType,
		MemberIDs: memberIDs,
		CreatedBy: createdBy,
		CreatedAt: createdAt,
	}, nil
}

func (r *ScyllaRoomRepo) GetUserRooms(ctx context.Context, userID string) ([]*Room, error) {
	iter := r.session.Query(`
		SELECT room_id FROM user_rooms WHERE user_id = ?`, userID,
	).WithContext(ctx).Iter()

	var roomIDs []string
	var roomID string
	for iter.Scan(&roomID) {
		roomIDs = append(roomIDs, roomID)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}

	rooms := make([]*Room, 0, len(roomIDs))
	for _, id := range roomIDs {
		room, err := r.GetRoom(ctx, id)
		if err != nil || room == nil {
			continue
		}
		for _, member := range room.MemberIDs {
			if member == userID {
				rooms = append(rooms, room)
				break
			}
		}
	}
	return rooms, nil
}

func (r *ScyllaRoomRepo) AddMember(ctx context.Context, roomID, userID string) error {
	room, err := r.GetRoom(ctx, roomID)
	if err != nil {
		return err
	}
	if err = ValidateMemberChange(room, userID, true); err != nil {
		return err
	}
	if err = r.changeRoster(ctx, room, userID, true); err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	if err := r.session.Query(`
		INSERT INTO room_members (room_id, user_id, joined_at, role) VALUES (?, ?, ?, ?)`,
		roomID, userID, now, "member",
	).WithContext(ctx).Exec(); err != nil {
		return err
	}
	_, err = r.session.Query(`
		INSERT INTO user_rooms (user_id, room_id, last_read_id, unread_count) VALUES (?, ?, ?, ?) IF NOT EXISTS`,
		userID, roomID, "", 0,
	).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	return err
}

func (r *ScyllaRoomRepo) RemoveMember(ctx context.Context, roomID, userID string) error {
	room, err := r.GetRoom(ctx, roomID)
	if err != nil {
		return err
	}
	if err = ValidateMemberChange(room, userID, false); err != nil {
		return err
	}
	if err = r.changeRoster(ctx, room, userID, false); err != nil {
		return err
	}
	if err := r.session.Query(`
		DELETE FROM room_members WHERE room_id = ? AND user_id = ?`,
		roomID, userID,
	).WithContext(ctx).Exec(); err != nil {
		return err
	}
	return r.session.Query(`
		DELETE FROM user_rooms WHERE user_id = ? AND room_id = ?`,
		userID, roomID,
	).WithContext(ctx).Exec()
}

func (r *ScyllaRoomRepo) getRoomMembers(ctx context.Context, roomID string) ([]string, error) {
	iter := r.session.Query(`
		SELECT user_id FROM room_members WHERE room_id = ?`, roomID,
	).WithContext(ctx).Iter()

	var members []string
	var userID string
	for iter.Scan(&userID) {
		members = append(members, userID)
	}
	return members, iter.Close()
}
