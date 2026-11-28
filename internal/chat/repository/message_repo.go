package repository

import (
	"context"
	"encoding/json"
	"time"

	"github.com/gocql/gocql"
	"github.com/redis/go-redis/v9"

	"github.com/megachat/megachat/internal/common/metrics"
)

func observeRedis(op string, start time.Time) {
	metrics.RedisLatency.WithLabelValues(op).Observe(time.Since(start).Seconds())
}

// Message represents a stored chat message.
type Message struct {
	Sequence      int64             `json:"sequence,omitempty"`
	PersistedAtMs int64             `json:"persisted_at_ms,omitempty"`
	ID            string            `json:"msg_id"`
	RoomID        string            `json:"room_id"`
	SenderID      string            `json:"sender_id"`
	Type          string            `json:"type"`
	Content       string            `json:"content"`
	TimestampMs   int64             `json:"timestamp_ms"`
	ReplyTo       string            `json:"reply_to,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// Room represents a chat room.
type Room struct {
	ID        string   `json:"room_id"`
	Name      string   `json:"name"`
	Type      string   `json:"type"` // direct, group, channel
	MemberIDs []string `json:"member_ids"`
	CreatedBy string   `json:"created_by"`
	CreatedAt int64    `json:"created_at"`
}

// MessageRepository defines persistence for chat messages.
// New messages are partitioned by (room_id, UTC creation month).
// Legacy unbucketed rows remain readable during the retention window.
// Clustering key: msg_id (ULID) — time-ordered, DESC for efficient history reads.
type MessageRepository interface {
	SaveMessage(ctx context.Context, msg *Message) error
	GetHistory(ctx context.Context, roomID, beforeID string, limit int) ([]*Message, error)
	GetMessage(ctx context.Context, roomID, msgID string) (*Message, error)
}

// RoomRepository defines persistence for rooms and membership.
type RoomRepository interface {
	CreateRoom(ctx context.Context, room *Room) error
	GetRoom(ctx context.Context, roomID string) (*Room, error)
	GetUserRooms(ctx context.Context, userID string) ([]*Room, error)
	AddMember(ctx context.Context, roomID, userID string) error
	RemoveMember(ctx context.Context, roomID, userID string) error
}

// ─── ScyllaDB message repository ────────────────────────────────────────────

// ScyllaMessageRepo implements MessageRepository against ScyllaDB.
// Schema is created by Migrate(); all queries use prepared-style bindings.
type ScyllaMessageRepo struct {
	session *gocql.Session
}

func NewScyllaMessageRepo(session *gocql.Session) *ScyllaMessageRepo {
	return &ScyllaMessageRepo{session: session}
}

func (r *ScyllaMessageRepo) legacyHistory(ctx context.Context, roomID, beforeID string, limit int) ([]*Message, error) {
	limit = historyFetchLimit(limit)

	var iter *gocql.Iter
	if beforeID == "" {
		iter = r.session.Query(`
			SELECT msg_id, sender_id, msg_type, content, timestamp_ms, reply_to, metadata
			FROM messages WHERE room_id = ?
			ORDER BY msg_id DESC LIMIT ?`,
			roomID, limit,
		).WithContext(ctx).Iter()
	} else {
		iter = r.session.Query(`
			SELECT msg_id, sender_id, msg_type, content, timestamp_ms, reply_to, metadata
			FROM messages WHERE room_id = ? AND msg_id < ?
			ORDER BY msg_id DESC LIMIT ?`,
			roomID, beforeID, limit,
		).WithContext(ctx).Iter()
	}

	var (
		msgs        []*Message
		msgID       string
		senderID    string
		msgType     string
		content     string
		timestampMs int64
		replyTo     string
		metadata    map[string]string
	)
	for iter.Scan(&msgID, &senderID, &msgType, &content, &timestampMs, &replyTo, &metadata) {
		msgs = append(msgs, &Message{
			ID:          msgID,
			RoomID:      roomID,
			SenderID:    senderID,
			Type:        msgType,
			Content:     content,
			TimestampMs: timestampMs,
			ReplyTo:     replyTo,
			Metadata:    metadata,
		})
		metadata = nil // reset for next iteration
	}
	return msgs, iter.Close()
}

func (r *ScyllaMessageRepo) legacyMessage(ctx context.Context, roomID, msgID string) (*Message, error) {
	var (
		senderID    string
		msgType     string
		content     string
		timestampMs int64
		replyTo     string
		metadata    map[string]string
	)
	err := r.session.Query(`
		SELECT sender_id, msg_type, content, timestamp_ms, reply_to, metadata
		FROM messages WHERE room_id = ? AND msg_id = ?`,
		roomID, msgID,
	).WithContext(ctx).Scan(&senderID, &msgType, &content, &timestampMs, &replyTo, &metadata)
	if err == gocql.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	return &Message{
		ID:          msgID,
		RoomID:      roomID,
		SenderID:    senderID,
		Type:        msgType,
		Content:     content,
		TimestampMs: timestampMs,
		ReplyTo:     replyTo,
		Metadata:    metadata,
	}, nil
}

// ─── Redis cache decorator ───────────────────────────────────────────────────

// CacheDecorator caches individual messages. History always reads storage
// because partial write-through caches cannot safely answer pagination.
type CacheDecorator struct {
	inner MessageRepository
	rdb   redis.UniversalClient
	ttl   time.Duration
}

func NewCacheDecorator(inner MessageRepository, rdb redis.UniversalClient, ttl time.Duration) *CacheDecorator {
	return &CacheDecorator{inner: inner, rdb: rdb, ttl: ttl}
}

func singleMsgKey(roomID, msgID string) string { return "msg:" + roomID + ":" + msgID }

func (c *CacheDecorator) SaveMessage(ctx context.Context, msg *Message) error {
	if err := c.inner.SaveMessage(ctx, msg); err != nil {
		return err
	}
	// History is read from ScyllaDB: a write-through sorted set cannot prove
	// completeness after eviction, expiry, or a failed cache write.
	data, err := json.Marshal(msg)
	if err == nil {
		_ = c.rdb.Set(ctx, singleMsgKey(msg.RoomID, msg.ID), data, c.ttl).Err()
	}
	return nil
}

func (c *CacheDecorator) GetHistory(ctx context.Context, roomID, beforeID string, limit int) ([]*Message, error) {
	return c.inner.GetHistory(ctx, roomID, beforeID, historyFetchLimit(limit))
}

// The service fetches one extra row to determine whether another page exists.
func historyFetchLimit(limit int) int {
	if limit <= 0 || limit > 101 {
		return 50
	}
	return limit
}

func (c *CacheDecorator) GetMessage(ctx context.Context, roomID, msgID string) (*Message, error) {
	key := singleMsgKey(roomID, msgID)
	start := time.Now()
	data, err := c.rdb.Get(ctx, key).Bytes()
	observeRedis("get", start)
	if err == nil {
		var msg Message
		if json.Unmarshal(data, &msg) == nil {
			return &msg, nil
		}
	}
	msg, err := c.inner.GetMessage(ctx, roomID, msgID)
	if err != nil || msg == nil {
		return msg, err
	}
	if data, jsonErr := json.Marshal(msg); jsonErr == nil {
		setStart := time.Now()
		c.rdb.Set(ctx, key, data, c.ttl)
		observeRedis("set", setStart)
	}

	return msg, nil
}
