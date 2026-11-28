package service

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/chat/repository"
)

// ── Fakes ─────────────────────────────────────────────────────────────────────

type fakeMsgRepo struct {
	mu         sync.Mutex
	saved      []*repository.Message
	saveErr    error
	history    []*repository.Message
	historyErr error
}

func (f *fakeMsgRepo) SaveMessage(_ context.Context, m *repository.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr != nil {
		return f.saveErr
	}
	f.saved = append(f.saved, m)
	return nil
}

func (f *fakeMsgRepo) GetHistory(_ context.Context, _, _ string, _ int) ([]*repository.Message, error) {
	return f.history, f.historyErr
}

func (f *fakeMsgRepo) GetMessage(_ context.Context, _, _ string) (*repository.Message, error) {
	return nil, nil
}

type fakeRoomRepo struct {
	rooms map[string]*repository.Room
	err   error
}

func (f *fakeRoomRepo) CreateRoom(_ context.Context, r *repository.Room) error {
	if f.rooms == nil {
		f.rooms = map[string]*repository.Room{}
	}
	f.rooms[r.ID] = r
	return nil
}
func (f *fakeRoomRepo) GetRoom(_ context.Context, id string) (*repository.Room, error) {
	return f.rooms[id], f.err
}
func (f *fakeRoomRepo) GetUserRooms(_ context.Context, _ string) ([]*repository.Room, error) {
	return nil, nil
}
func (f *fakeRoomRepo) AddMember(_ context.Context, _, _ string) error    { return nil }
func (f *fakeRoomRepo) RemoveMember(_ context.Context, _, _ string) error { return nil }

// ── Tests ─────────────────────────────────────────────────────────────────────

func TestProcessIncomingMessage_PersistsAndFillsDefaults(t *testing.T) {
	mr := &fakeMsgRepo{}
	rr := &fakeRoomRepo{rooms: map[string]*repository.Room{
		"room-1": {ID: "room-1", MemberIDs: []string{"u1", "u2"}},
	}}
	svc := NewChatService(mr, rr, nil, zerolog.Nop())

	// Provide the id (assigned upstream by the gateway) but omit TimestampMs —
	// the service must fill the timestamp while preserving the id as-is.
	data, _ := json.Marshal(map[string]any{
		"msg_id":    "01HXYZ1234567890ABCDEFGHIJ",
		"room_id":   "room-1",
		"sender_id": "u1",
		"content":   "hi",
		"type":      "text",
	})
	if err := svc.ProcessIncomingMessage(context.Background(), data); err != nil {
		t.Fatalf("ProcessIncomingMessage: %v", err)
	}
	if len(mr.saved) != 1 {
		t.Fatalf("saved: want 1, got %d", len(mr.saved))
	}
	got := mr.saved[0]
	if got.ID != "01HXYZ1234567890ABCDEFGHIJ" {
		t.Errorf("expected id preserved, got %q", got.ID)
	}
	if got.TimestampMs == 0 {
		t.Error("expected TimestampMs to be auto-filled")
	}
}

func TestProcessIncomingMessage_RejectsInvalidPayloads(t *testing.T) {
	svc := NewChatService(&fakeMsgRepo{}, &fakeRoomRepo{}, nil, zerolog.Nop())
	cases := []struct {
		name string
		data []byte
	}{
		{"malformed JSON", []byte("{not json")},
		{"missing room_id", mustJSON(t, map[string]any{"sender_id": "u", "content": "c"})},
		{"missing sender_id", mustJSON(t, map[string]any{"room_id": "r", "content": "c"})},
		{"missing content", mustJSON(t, map[string]any{"room_id": "r", "sender_id": "u"})},
		{"missing id", mustJSON(t, map[string]any{"room_id": "r", "sender_id": "u", "content": "c"})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := svc.ProcessIncomingMessage(context.Background(), tc.data); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestProcessIncomingMessage_PropagatesPersistError(t *testing.T) {
	want := errors.New("scylla down")
	mr := &fakeMsgRepo{saveErr: want}
	svc := NewChatService(mr, &fakeRoomRepo{}, nil, zerolog.Nop())

	data := mustJSON(t, map[string]any{
		"msg_id": "m1", "room_id": "r1", "sender_id": "u1", "content": "hi",
	})
	if err := svc.ProcessIncomingMessage(context.Background(), data); err == nil {
		t.Fatal("expected error propagated from repo")
	}
}

func TestGetHistory_HasMoreFlag(t *testing.T) {
	mr := &fakeMsgRepo{}
	// repo returns limit+1 entries → hasMore must be true and service trims.
	for i := 0; i < 11; i++ {
		mr.history = append(mr.history, &repository.Message{ID: "m"})
	}
	svc := NewChatService(mr, &fakeRoomRepo{}, nil, zerolog.Nop())

	msgs, hasMore, err := svc.GetHistory(context.Background(), "r1", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if !hasMore {
		t.Fatal("hasMore: want true")
	}
	if len(msgs) != 10 {
		t.Fatalf("trim: want 10, got %d", len(msgs))
	}
}

func TestCreateRoom_AddsCreatorIfMissingAndWritesSystemMsg(t *testing.T) {
	mr := &fakeMsgRepo{}
	rr := &fakeRoomRepo{}
	svc := NewChatService(mr, rr, nil, zerolog.Nop())

	room, err := svc.CreateRoom(context.Background(), "eng", "group", "alice", []string{"bob"})
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	hasAlice := false
	for _, id := range room.MemberIDs {
		if id == "alice" {
			hasAlice = true
			break
		}
	}
	if !hasAlice {
		t.Fatal("creator must be included in member list")
	}
	if len(mr.saved) != 1 || mr.saved[0].Type != "system" {
		t.Fatalf("expected a system message to be saved, got %+v", mr.saved)
	}
}

func TestFilterSender(t *testing.T) {
	got := filterSender([]string{"a", "b", "c"}, "b")
	if len(got) != 2 || got[0] != "a" || got[1] != "c" {
		t.Fatalf("filterSender: got %v", got)
	}
}

func TestDeterminePriority(t *testing.T) {
	if determinePriority(&repository.Room{Type: "direct"}, nil) != "high" {
		t.Fatal("direct rooms should be high priority")
	}
	if determinePriority(&repository.Room{Type: "group"}, nil) != "normal" {
		t.Fatal("non-direct rooms should be normal priority")
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type fakePushPublisher struct {
	calls    int
	fail     bool
	payloads [][]byte
	opts     []int
}

func (p *fakePushPublisher) PublishMsg(_ context.Context, msg *natsgo.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	data := msg.Data
	p.calls++
	p.payloads = append(p.payloads, data)
	p.opts = append(p.opts, len(opts))
	if p.fail {
		return nil, errors.New("NATS unavailable")
	}
	return &jetstream.PubAck{}, nil
}
func TestDeliveryFailuresRemainRetryable(t *testing.T) {
	data := []byte(`{"msg_id":"m1","room_id":"r1","sender_id":"u1","content":"hello","timestamp_ms":123}`)
	for _, failure := range []string{"lookup", "missing room", "publish"} {
		t.Run(failure, func(t *testing.T) {
			mr := &fakeMsgRepo{}
			rr := &fakeRoomRepo{rooms: map[string]*repository.Room{"r1": {ID: "r1", MemberIDs: []string{"u1", "u2"}}}}
			pub := &fakePushPublisher{}
			switch failure {
			case "lookup":
				rr.err = errors.New("db down")
			case "missing room":
				delete(rr.rooms, "r1")
			case "publish":
				pub.fail = true
			}
			svc := NewChatService(mr, rr, pub, zerolog.Nop())
			if err := svc.ProcessIncomingMessage(context.Background(), data); err == nil {
				t.Fatal("failure would be acknowledged")
			}
			rr.err = nil
			rr.rooms["r1"] = &repository.Room{ID: "r1", MemberIDs: []string{"u1", "u2"}}
			pub.fail = false
			if err := svc.ProcessIncomingMessage(context.Background(), data); err != nil {
				t.Fatal(err)
			}
			if len(mr.saved) != 2 || mr.saved[0].ID != mr.saved[1].ID {
				t.Fatal("retry must preserve message identity")
			}
			if pub.opts[len(pub.opts)-1] == 0 {
				t.Fatal("missing deduplication option")
			}
		})
	}
}
func TestHistoryMaximumPageIncludesLookahead(t *testing.T) {
	mr := &fakeMsgRepo{}
	for i := 0; i < 101; i++ {
		mr.history = append(mr.history, &repository.Message{ID: "m"})
	}
	svc := NewChatService(mr, &fakeRoomRepo{}, nil, zerolog.Nop())
	msgs, more, err := svc.GetHistory(context.Background(), "r1", "", 100)
	if err != nil || !more || len(msgs) != 100 {
		t.Fatalf("len=%d more=%v err=%v", len(msgs), more, err)
	}
}
