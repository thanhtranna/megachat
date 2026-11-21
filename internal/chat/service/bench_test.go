package service

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/chat/repository"
)

// --- mock repositories ---

type mockMsgRepo struct{}

func (m *mockMsgRepo) SaveMessage(_ context.Context, _ *repository.Message) error { return nil }
func (m *mockMsgRepo) GetHistory(_ context.Context, _ string, _ string, limit int) ([]*repository.Message, error) {
	msgs := make([]*repository.Message, limit)
	for i := range limit {
		msgs[i] = &repository.Message{ID: fmt.Sprintf("msg-%d", i), RoomID: "room-1", SenderID: "user-1", Content: "hello"}
	}
	return msgs, nil
}
func (m *mockMsgRepo) GetMessage(_ context.Context, _, _ string) (*repository.Message, error) {
	return &repository.Message{ID: "msg-1", RoomID: "room-1", SenderID: "user-1", Content: "hello"}, nil
}

type mockRoomRepo struct {
	room *repository.Room
}

func (m *mockRoomRepo) CreateRoom(_ context.Context, _ *repository.Room) error { return nil }
func (m *mockRoomRepo) GetRoom(_ context.Context, _ string) (*repository.Room, error) {
	return m.room, nil
}
func (m *mockRoomRepo) GetUserRooms(_ context.Context, _ string) ([]*repository.Room, error) {
	return []*repository.Room{m.room}, nil
}
func (m *mockRoomRepo) AddMember(_ context.Context, _, _ string) error    { return nil }
func (m *mockRoomRepo) RemoveMember(_ context.Context, _, _ string) error { return nil }

// --- helpers ---

func newTestChatService(roomType string, members []string) *ChatService {
	room := &repository.Room{
		ID:        "room-1",
		Name:      "bench-room",
		Type:      roomType,
		MemberIDs: members,
		CreatedBy: members[0],
	}
	return NewChatService(&mockMsgRepo{}, &mockRoomRepo{room: room}, nil, zerolog.Nop())
}

// --- benchmarks ---

// BenchmarkProcessIncomingMessage is the critical hot path benchmark.
// Target: <5ms p99. This benchmark exercises JSON unmarshal, validation,
// mock persist, room lookup, and push envelope marshal. The id is assigned
// upstream (by the gateway) as in production; the service no longer mints one.
func BenchmarkProcessIncomingMessage(b *testing.B) {
	svc := newTestChatService("group", []string{"user-1", "user-2", "user-3"})
	msg := repository.Message{
		ID:       "01HXYZ1234567890ABCDEFGHIJ",
		RoomID:   "room-1",
		SenderID: "user-1",
		Type:     "text",
		Content:  "Hello world, this is a benchmark message",
	}
	data, _ := json.Marshal(msg)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = svc.ProcessIncomingMessage(ctx, data)
	}
}

// BenchmarkProcessIncomingMessage_WithID benchmarks the path where the
// client has already assigned a ULID (no ULID generation needed).
func BenchmarkProcessIncomingMessage_WithID(b *testing.B) {
	svc := newTestChatService("group", []string{"user-1", "user-2", "user-3"})
	msg := repository.Message{
		ID:       "01HXYZ1234567890ABCDEFGHIJ",
		RoomID:   "room-1",
		SenderID: "user-1",
		Type:     "text",
		Content:  "Hello world",
	}
	data, _ := json.Marshal(msg)
	ctx := context.Background()
	for b.Loop() {
		_ = svc.ProcessIncomingMessage(ctx, data)
	}
}

// BenchmarkProcessIncomingMessage_DirectRoom benchmarks DM delivery where
// determinePriority returns "high" — a slightly different code path.
func BenchmarkProcessIncomingMessage_DirectRoom(b *testing.B) {
	svc := newTestChatService("direct", []string{"user-1", "user-2"})
	msg := repository.Message{
		ID:       "01HXYZ1234567890ABCDEFGHIJ",
		RoomID:   "room-1",
		SenderID: "user-1",
		Type:     "text",
		Content:  "Hey",
	}
	data, _ := json.Marshal(msg)
	ctx := context.Background()
	for b.Loop() {
		_ = svc.ProcessIncomingMessage(ctx, data)
	}
}

func BenchmarkProcessIncomingMessage_Parallel(b *testing.B) {
	svc := newTestChatService("group", []string{"user-1", "user-2", "user-3"})
	msg := repository.Message{
		ID:       "01HXYZ1234567890ABCDEFGHIJ",
		RoomID:   "room-1",
		SenderID: "user-1",
		Type:     "text",
		Content:  "Hello world",
	}
	data, _ := json.Marshal(msg)
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = svc.ProcessIncomingMessage(ctx, data)
		}
	})
}

func BenchmarkGetHistory(b *testing.B) {
	svc := newTestChatService("group", []string{"user-1", "user-2"})
	ctx := context.Background()
	for b.Loop() {
		_, _, _ = svc.GetHistory(ctx, "room-1", "", 50)
	}
}

func BenchmarkCreateRoom(b *testing.B) {
	svc := newTestChatService("group", []string{"user-1", "user-2", "user-3"})
	ctx := context.Background()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		_, _ = svc.CreateRoom(ctx, fmt.Sprintf("room-%d", i), "group", "user-1", []string{"user-1", "user-2"})
		i++
	}
}

func BenchmarkFilterSender(b *testing.B) {
	members := []string{"user-1", "user-2", "user-3", "user-4", "user-5"}
	b.ReportAllocs()
	for b.Loop() {
		filterSender(members, "user-3")
	}
}

func BenchmarkFilterSender_LargeRoom(b *testing.B) {
	members := make([]string, 500)
	for i := range members {
		members[i] = fmt.Sprintf("user-%d", i)
	}
	b.ReportAllocs()
	for b.Loop() {
		filterSender(members, "user-250")
	}
}

func BenchmarkDeterminePriority(b *testing.B) {
	roomDirect := &repository.Room{Type: "direct"}
	roomGroup := &repository.Room{Type: "group"}
	msg := &repository.Message{Content: "hello"}
	for b.Loop() {
		determinePriority(roomDirect, msg)
		determinePriority(roomGroup, msg)
	}
}
