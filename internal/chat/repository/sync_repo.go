package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/gocql/gocql"

	"github.com/megachat/megachat/internal/common/metrics"
)

type Receipt struct {
	DeliveredSequence int64  `json:"delivered_sequence"`
	ReadSequence      int64  `json:"read_sequence"`
	UserID            string `json:"user_id"`
	DeliveredID       string `json:"delivered_id"`
	ReadID            string `json:"read_id"`
}
type SyncRepository interface {
	After(context.Context, string, string, int) ([]*Message, error)
	GetMessage(context.Context, string, string) (*Message, error)
	Advance(context.Context, string, string, string, string) error
	Receipts(context.Context, string) ([]Receipt, error)
}
type ScyllaSyncRepo struct{ DB *gocql.Session }

func (s ScyllaSyncRepo) GetMessage(ctx context.Context, room, id string) (*Message, error) {
	return NewScyllaMessageRepo(s.DB).GetMessage(ctx, room, id)
}
func (s ScyllaSyncRepo) After(ctx context.Context, room, after string, limit int) ([]*Message, error) {
	if limit < 1 || limit > 101 {
		limit = 101
	}
	newRows, err := NewScyllaMessageRepo(s.DB).bucketMessages(ctx, room, after, limit, true)
	if err != nil {
		return nil, err
	}
	iter := s.DB.Query(`SELECT msg_id,sender_id,msg_type,content,timestamp_ms,reply_to,metadata FROM messages WHERE room_id=? AND msg_id>? ORDER BY msg_id ASC LIMIT ?`, room, after, limit).WithContext(ctx).Iter()
	out := []*Message{}
	for {
		m := &Message{RoomID: room}
		if !iter.Scan(&m.ID, &m.SenderID, &m.Type, &m.Content, &m.TimestampMs, &m.ReplyTo, &m.Metadata) {
			break
		}
		out = append(out, m)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	return mergeMessages(newRows, out, limit, true), nil
}
func (s ScyllaSyncRepo) Advance(ctx context.Context, room, user, kind, id string) error {
	if kind != "delivered" && kind != "read" {
		return fmt.Errorf("invalid receipt kind")
	}
	msg, err := s.GetMessage(ctx, room, id)
	if err != nil {
		return err
	}
	if msg == nil {
		return fmt.Errorf("message not persisted")
	}
	if msg.Sequence == 0 {
		// An explicit receipt of a legacy row enrolls it in the commit journal.
		if err = NewScyllaMessageRepo(s.DB).SaveMessage(ctx, msg); err != nil {
			return err
		}
	}
	_, err = s.DB.Query(`INSERT INTO room_receipts_v2 (room_id,user_id,delivered_seq,read_seq,delivered_id,read_id) VALUES (?,?,0,0,'','') IF NOT EXISTS`, room, user).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return err
	}
	kinds := []string{"delivered"}
	if kind == "read" {
		kinds = append(kinds, "read")
	}
	for _, k := range kinds {
		applied, err := s.DB.Query(fmt.Sprintf(`UPDATE room_receipts_v2 SET %s_seq=?,%s_id=? WHERE room_id=? AND user_id=? IF %s_seq<?`, k, k, k), msg.Sequence, id, room, user, msg.Sequence).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{})
		if err != nil {
			return err
		}
		if applied {
			metrics.ReceiptProgress.WithLabelValues(k).Inc()
			metrics.ReceiptLag.WithLabelValues(k).Observe(max(0, time.Since(time.UnixMilli(msg.TimestampMs)).Seconds()))
		}
	}
	return nil
}

func (s ScyllaSyncRepo) Receipts(ctx context.Context, room string) ([]Receipt, error) {
	iter := s.DB.Query(`SELECT user_id,delivered_id,read_id,delivered_seq,read_seq FROM room_receipts_v2 WHERE room_id=?`, room).Consistency(gocql.Quorum).WithContext(ctx).Iter()
	out := []Receipt{}
	for {
		var r Receipt
		if !iter.Scan(&r.UserID, &r.DeliveredID, &r.ReadID, &r.DeliveredSequence, &r.ReadSequence) {
			break
		}
		out = append(out, r)
	}
	return out, iter.Close()
}

func (s ScyllaSyncRepo) Head(ctx context.Context, room string) (int64, error) {
	return NewScyllaMessageRepo(s.DB).Head(ctx, room)
}
func (s ScyllaSyncRepo) AfterSequence(ctx context.Context, room string, after int64, limit int) ([]*Message, int64, error) {
	return NewScyllaMessageRepo(s.DB).AfterSequence(ctx, room, after, limit)
}
