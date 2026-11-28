package service

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/oklog/ulid/v2"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel/trace"

	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/common/metrics"
	"github.com/megachat/megachat/internal/common/tracing"
)

type pushPublisher interface {
	PublishMsg(context.Context, *natsgo.Msg, ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// ChatService orchestrates message processing:
// 1. Consume from NATS (chat.room.{room_id})
// 2. Validate & enrich message
// 3. Persist to ScyllaDB (idempotent)
// 4. Update Redis cache
// 5. Publish push envelope to push.deliver.{room_id} for fan-out
type ChatService struct {
	msgRepo  repository.MessageRepository
	roomRepo repository.RoomRepository
	js       pushPublisher // nil-safe: skips publish when nil
	log      zerolog.Logger
}

func NewChatService(
	msgRepo repository.MessageRepository,
	roomRepo repository.RoomRepository,
	js pushPublisher,
	log zerolog.Logger,
) *ChatService {
	return &ChatService{
		msgRepo:  msgRepo,
		roomRepo: roomRepo,
		js:       js,
		log:      log,
	}
}

// ProcessIncomingMessage handles a raw message from the NATS consumer.
// Hot path — target <5ms p99.
func (s *ChatService) ProcessIncomingMessage(ctx context.Context, data []byte) (err error) {
	ctx, span := tracing.Start(ctx, "chat process", trace.SpanKindConsumer)
	defer func() { tracing.End(span, err) }()
	start := time.Now()

	var msg repository.Message
	if err := json.Unmarshal(data, &msg); err != nil {
		s.log.Error().Err(err).Msg("failed to unmarshal message")
		return fmt.Errorf("unmarshal: %w", err)
	}

	if msg.RoomID == "" || msg.SenderID == "" || msg.Content == "" {
		return fmt.Errorf("invalid message: missing required fields")
	}

	// msg.ID is the idempotency key for ScyllaDB persistence and the NATS
	// dedup window. Minting one here would run again on every at-least-once
	// redelivery and persist the same logical message under a new id, so a
	// missing id is a permanent rejection routed to the DLQ. The producer
	// (the gateway) always assigns a ULID upstream of this dedup boundary.
	if msg.ID == "" {
		return fmt.Errorf("invalid message: missing id")
	}
	if msg.TimestampMs == 0 {
		msg.TimestampMs = time.Now().UnixMilli()
	}

	// Step 1: Persist (idempotent — same msg_id is a no-op in ScyllaDB)
	persistStart := time.Now()
	persistCtx, persistSpan := tracing.Start(ctx, "message persist", trace.SpanKindClient)
	persistErr := s.msgRepo.SaveMessage(persistCtx, &msg)
	tracing.End(persistSpan, persistErr)
	if err := persistErr; err != nil {
		metrics.PersistenceAttempts.WithLabelValues("error").Inc()
		s.log.Error().Err(err).Str("msg_id", msg.ID).Msg("failed to persist message")
		metrics.ScyllaLatency.WithLabelValues("insert_msg").Observe(time.Since(persistStart).Seconds())
		return fmt.Errorf("persist: %w", err)
	}
	metrics.ScyllaLatency.WithLabelValues("insert_msg").Observe(time.Since(persistStart).Seconds())
	metrics.PersistenceAttempts.WithLabelValues("success").Inc()
	metrics.PersistenceLag.Observe(max(0, time.Since(time.UnixMilli(msg.TimestampMs)).Seconds()))
	metrics.MessageLatency.WithLabelValues("persist").Observe(time.Since(start).Seconds())

	// Step 2: Fetch room members for push fan-out
	room, err := s.roomRepo.GetRoom(ctx, msg.RoomID)
	if err != nil {
		s.log.Error().Err(err).Str("room_id", msg.RoomID).Msg("failed to get room")
		return fmt.Errorf("get room: %w", err)
	}

	if room == nil {
		return fmt.Errorf("room %s not found", msg.RoomID)
	}

	// Step 3: Publish push envelope
	if room != nil && s.js != nil {
		envelope := map[string]any{
			"msg_id":        msg.ID,
			"room_id":       msg.RoomID,
			"sender_id":     msg.SenderID,
			"recipient_ids": filterSender(room.MemberIDs, msg.SenderID),
			"message":       msg,
			"priority":      determinePriority(room, &msg),
		}
		pushData, _ := json.Marshal(envelope)

		pushCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if _, err := s.js.PublishMsg(pushCtx, &natsgo.Msg{Subject: "push.deliver." + msg.RoomID, Data: pushData, Header: tracing.Headers(pushCtx)}, jetstream.WithMsgID(msg.RoomID+":"+msg.ID)); err != nil {
			return fmt.Errorf("publish push envelope: %w", err)
		}
	}

	metrics.MessageLatency.WithLabelValues("total").Observe(time.Since(start).Seconds())
	return nil
}

// GetHistory returns paginated message history for a room.
func (s *ChatService) GetHistory(ctx context.Context, roomID, beforeID string, limit int) ([]*repository.Message, bool, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	messages, err := s.msgRepo.GetHistory(ctx, roomID, beforeID, limit+1)
	if err != nil {
		return nil, false, err
	}

	hasMore := len(messages) > limit
	if hasMore {
		messages = messages[:limit]
	}

	return messages, hasMore, nil
}

// CreateRoom creates a new room and posts a system message.
func (s *ChatService) CreateRoom(ctx context.Context, name, roomType, createdBy string, memberIDs []string) (*repository.Room, error) {
	roomID := ulid.MustNew(ulid.Timestamp(time.Now()), rand.Reader).String()

	var err error
	name, roomType, memberIDs, err = repository.NormalizeRoom(name, roomType, createdBy, memberIDs)
	if err != nil {
		return nil, err
	}

	room := &repository.Room{
		ID:        roomID,
		Name:      name,
		Type:      roomType,
		MemberIDs: memberIDs,
		CreatedBy: createdBy,
		CreatedAt: time.Now().UnixMilli(),
	}
	if err := s.roomRepo.CreateRoom(ctx, room); err != nil {
		return nil, fmt.Errorf("create room: %w", err)
	}

	sysMsg := &repository.Message{
		ID:          ulid.MustNew(ulid.Timestamp(time.Now()), rand.Reader).String(),
		RoomID:      roomID,
		SenderID:    "system",
		Type:        "system",
		Content:     fmt.Sprintf("Room '%s' created by %s", name, createdBy),
		TimestampMs: time.Now().UnixMilli(),
	}
	if err := s.msgRepo.SaveMessage(ctx, sysMsg); err != nil {
		s.log.Warn().Err(err).Str("room_id", roomID).Msg("room created but system message failed")
	}

	return room, nil
}

// GetRoom returns room metadata.
func (s *ChatService) GetRoom(ctx context.Context, roomID string) (*repository.Room, error) {
	return s.roomRepo.GetRoom(ctx, roomID)
}

// AddMember adds a user to an existing room.
func (s *ChatService) AddMember(ctx context.Context, roomID, userID string) error {
	if err := repository.ValidateID(roomID); err != nil {
		return err
	}
	room, err := s.roomRepo.GetRoom(ctx, roomID)
	if err != nil {
		return err
	}
	if err = repository.ValidateMemberChange(room, userID, true); err != nil {
		return err
	}
	return s.roomRepo.AddMember(ctx, roomID, userID)
}

// RemoveMember removes a user from a room.
func (s *ChatService) RemoveMember(ctx context.Context, roomID, userID string) error {
	if err := repository.ValidateID(roomID); err != nil {
		return err
	}
	room, err := s.roomRepo.GetRoom(ctx, roomID)
	if err != nil {
		return err
	}
	if err = repository.ValidateMemberChange(room, userID, false); err != nil {
		return err
	}
	return s.roomRepo.RemoveMember(ctx, roomID, userID)
}

func filterSender(memberIDs []string, senderID string) []string {
	result := make([]string, 0, len(memberIDs))
	for _, id := range memberIDs {
		if id != senderID {
			result = append(result, id)
		}
	}
	return result
}

func determinePriority(room *repository.Room, _ *repository.Message) string {
	if room.Type == "direct" {
		return "high"
	}
	return "normal"
}

func (s *ChatService) IsMember(ctx context.Context, roomID, userID string) (bool, error) {
	room, err := s.roomRepo.GetRoom(ctx, roomID)
	if err != nil || room == nil {
		return false, err
	}
	for _, id := range room.MemberIDs {
		if id == userID {
			return true, nil
		}
	}
	return false, nil
}
func (s *ChatService) GetUserRooms(ctx context.Context, userID string) ([]*repository.Room, error) {
	return s.roomRepo.GetUserRooms(ctx, userID)
}
