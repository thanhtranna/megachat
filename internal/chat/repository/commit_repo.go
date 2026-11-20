package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/gocql/gocql"
	"github.com/oklog/ulid/v2"
)

const retention = 365 * 24 * time.Hour
const segmentSize int64 = 10000

var ErrCursorExpired = errors.New("cursor history expired; reload snapshot")
var ErrCursorAhead = errors.New("cursor exceeds committed sequence")
var ErrCommitBusy = errors.New("room commit contention; retry")

func MessageBucket(id string) (string, error) {
	u, err := ulid.ParseStrict(id)
	if err != nil {
		return "", err
	}
	return time.UnixMilli(int64(u.Time())).UTC().Format("2006-01"), nil
}
func (r *ScyllaMessageRepo) head(ctx context.Context, room string) (int64, string, error) {
	var seq int64
	var pending string
	err := r.session.Query(`SELECT committed,pending FROM room_commits WHERE room_id=?`, room).Consistency(gocql.Quorum).WithContext(ctx).Scan(&seq, &pending)
	if err == gocql.ErrNotFound {
		return 0, "", nil
	}
	return seq, pending, err
}
func (r *ScyllaMessageRepo) Head(ctx context.Context, room string) (int64, error) {
	n, _, err := r.head(ctx, room)
	return n, err
}
func (r *ScyllaMessageRepo) rawMessage(ctx context.Context, room, id string) (*Message, error) {
	bucket, err := MessageBucket(id)
	if err != nil {
		return nil, err
	}
	var body string
	err = r.session.Query(`SELECT body FROM messages_v2 WHERE room_id=? AND bucket=? AND msg_id=?`, room, bucket, id).Consistency(gocql.Quorum).WithContext(ctx).Scan(&body)
	if err == gocql.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var msg Message
	err = json.Unmarshal([]byte(body), &msg)
	return &msg, err
}

// SaveMessage is a recoverable per-room commit protocol. The LWT reservation
// contains the whole payload. Any writer can help complete it after a crash.
// No cursor exposes a sequence until all associated rows are durably written.
func (r *ScyllaMessageRepo) SaveMessage(ctx context.Context, msg *Message) error {
	if _, err := MessageBucket(msg.ID); err != nil {
		return err
	}
	_, err := r.session.Query(`INSERT INTO room_commits (room_id,committed,pending) VALUES (?,0,'') IF NOT EXISTS`, msg.RoomID).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 64; attempt++ {
		seq, pending, err := r.head(ctx, msg.RoomID)
		if err != nil {
			return err
		}
		if pending != "" {
			if err = r.finish(ctx, msg.RoomID, seq, pending); err != nil {
				return err
			}
			continue
		}
		old, err := r.rawMessage(ctx, msg.RoomID, msg.ID)
		if err != nil {
			return err
		}
		if old != nil && old.Sequence <= seq {
			*msg = *old
			return nil
		}
		// Legacy rows remain readable; backfill adds a sequence without changing ID.
		candidate := *msg
		candidate.Sequence = seq + 1
		candidate.PersistedAtMs = time.Now().UnixMilli()
		body, err := json.Marshal(candidate)
		if err != nil {
			return err
		}
		applied, err := r.session.Query(`UPDATE room_commits SET pending=? WHERE room_id=? IF committed=? AND pending=''`, string(body), msg.RoomID, seq).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{})
		if err != nil {
			return err
		}
		if !applied {
			continue
		}
		if err = r.finish(ctx, msg.RoomID, seq, string(body)); err != nil {
			return err
		}
		*msg = candidate
		return nil
	}
	return ErrCommitBusy
}
func (r *ScyllaMessageRepo) finish(ctx context.Context, room string, seq int64, body string) error {
	var msg Message
	if err := json.Unmarshal([]byte(body), &msg); err != nil {
		return err
	}
	if msg.RoomID != room || msg.Sequence != seq+1 {
		return errors.New("invalid pending commit")
	}
	bucket, err := MessageBucket(msg.ID)
	if err != nil {
		return err
	}
	ttl := int(time.Until(time.UnixMilli(msg.PersistedAtMs).Add(retention)).Seconds())
	if ttl < 1 {
		return errors.New("pending commit exceeded retention; operator repair required")
	}
	// Every helper writes identical values, with the original expiry.
	for _, q := range []*gocql.Query{
		r.session.Query(`INSERT INTO message_buckets (room_id,bucket) VALUES (?,?) USING TTL ?`, room, bucket, int(retention.Seconds())),
		r.session.Query(`INSERT INTO messages_v2 (room_id,bucket,msg_id,body) VALUES (?,?,?,?) USING TTL ?`, room, bucket, msg.ID, body, ttl),
		r.session.Query(`INSERT INTO room_commit_log (room_id,segment,sequence,body) VALUES (?,?,?,?) USING TTL ?`, room, (msg.Sequence-1)/segmentSize, msg.Sequence, body, ttl),
	} {
		if err = q.Consistency(gocql.Quorum).WithContext(ctx).Exec(); err != nil {
			return err
		}
	}
	_, err = r.session.Query(`UPDATE room_commits SET committed=?,pending='' WHERE room_id=? IF committed=? AND pending=?`, msg.Sequence, room, seq, body).Consistency(gocql.Quorum).SerialConsistency(gocql.Serial).WithContext(ctx).MapScanCAS(map[string]interface{}{})
	return err
}
func (r *ScyllaMessageRepo) GetMessage(ctx context.Context, room, id string) (*Message, error) {
	msg, err := r.rawMessage(ctx, room, id)
	if err != nil {
		return nil, err
	}
	if msg == nil {
		return r.legacyMessage(ctx, room, id)
	}
	head, err := r.Head(ctx, room)
	if err != nil {
		return nil, err
	}
	if msg.Sequence > head {
		return nil, nil
	}
	return msg, nil
}
func (r *ScyllaMessageRepo) bucketMessages(ctx context.Context, room, cursor string, limit int, ascending bool) ([]*Message, error) {
	iter := r.session.Query(`SELECT bucket FROM message_buckets WHERE room_id=?`, room).Consistency(gocql.Quorum).WithContext(ctx).Iter()
	buckets := []string{}
	var bucket string
	for iter.Scan(&bucket) {
		buckets = append(buckets, bucket)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	sort.Strings(buckets)
	if !ascending {
		sort.Sort(sort.Reverse(sort.StringSlice(buckets)))
	}
	head, err := r.Head(ctx, room)
	if err != nil {
		return nil, err
	}
	cursorBucket := ""
	if cursor != "" {
		cursorBucket, err = MessageBucket(cursor)
		if err != nil {
			return nil, err
		}
	}
	out := []*Message{}
	for _, b := range buckets {
		if cursorBucket != "" && ((ascending && b < cursorBucket) || (!ascending && b > cursorBucket)) {
			continue
		}
		query := `SELECT body FROM messages_v2 WHERE room_id=? AND bucket=?`
		args := []interface{}{room, b}
		if cursor != "" {
			if ascending {
				query += ` AND msg_id>?`
			} else {
				query += ` AND msg_id<?`
			}
			args = append(args, cursor)
		}
		if ascending {
			query += ` ORDER BY msg_id ASC`
		} else {
			query += ` ORDER BY msg_id DESC`
		}
		query += ` LIMIT ?`
		args = append(args, limit-len(out)+1)
		rows := r.session.Query(query, args...).Consistency(gocql.Quorum).WithContext(ctx).Iter()
		var body string
		for rows.Scan(&body) {
			var m Message
			if err = json.Unmarshal([]byte(body), &m); err != nil {
				_ = rows.Close()
				return nil, err
			}
			if m.Sequence <= head && len(out) < limit {
				out = append(out, &m)
			}
		}
		if err = rows.Close(); err != nil {
			return nil, err
		}
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}
func mergeMessages(a, b []*Message, limit int, ascending bool) []*Message {
	all := map[string]*Message{}
	for _, m := range b {
		all[m.ID] = m
	}
	for _, m := range a {
		all[m.ID] = m
	}
	out := make([]*Message, 0, len(all))
	for _, m := range all {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		if ascending {
			return out[i].ID < out[j].ID
		}
		return out[i].ID > out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}
func (r *ScyllaMessageRepo) GetHistory(ctx context.Context, room, before string, limit int) ([]*Message, error) {
	limit = historyFetchLimit(limit)
	rows, err := r.bucketMessages(ctx, room, before, limit, false)
	if err != nil {
		return nil, err
	}
	legacy, err := r.legacyHistory(ctx, room, before, limit)
	if err != nil {
		return nil, err
	}
	return mergeMessages(rows, legacy, limit, false), nil
}

// AfterSequence returns only contiguous committed rows; retention gaps are explicit.
func (r *ScyllaMessageRepo) AfterSequence(ctx context.Context, room string, after int64, limit int) ([]*Message, int64, error) {
	head, err := r.Head(ctx, room)
	if err != nil {
		return nil, 0, err
	}
	if after < 0 || after > head {
		return nil, head, ErrCursorAhead
	}
	limit = historyFetchLimit(limit)
	out := []*Message{}
	for next := after + 1; next <= head && len(out) < limit; {
		segment := (next - 1) / segmentSize
		end := min(head, (segment+1)*segmentSize)
		rows := r.session.Query(`SELECT sequence,body FROM room_commit_log WHERE room_id=? AND segment=? AND sequence>=? AND sequence<=? LIMIT ?`, room, segment, next, end, limit-len(out)).Consistency(gocql.Quorum).WithContext(ctx).Iter()
		var seq int64
		var body string
		found := false
		for rows.Scan(&seq, &body) {
			found = true
			if seq != next {
				_ = rows.Close()
				return nil, head, ErrCursorExpired
			}
			var m Message
			if err = json.Unmarshal([]byte(body), &m); err != nil {
				_ = rows.Close()
				return nil, head, err
			}
			out = append(out, &m)
			next++
		}
		if err = rows.Close(); err != nil {
			return nil, head, err
		}
		if !found {
			return nil, head, ErrCursorExpired
		}
	}
	return out, head, nil
}
func ParseCursor(raw string) (int64, error) {
	var n int64
	if raw == "" {
		return 0, nil
	}
	// Decimal only, canonical and safe to round-trip as a JSON string.
	for _, c := range raw {
		if c < '0' || c > '9' {
			return 0, ErrCursorAhead
		}
	}
	if len(raw) > 1 && raw[0] == '0' {
		return 0, ErrCursorAhead
	}
	if _, err := fmt.Sscan(raw, &n); err != nil || n < 0 {
		return 0, ErrCursorAhead
	}
	return n, nil
}
