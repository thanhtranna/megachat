package handler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/megachat/megachat/internal/gateway/ws"
	"github.com/rs/zerolog"
)

type memoryIdentity struct{ entries map[string]MessageIdentity }

func (m *memoryIdentity) Reserve(_ context.Context, u, r, c string, v MessageIdentity) (MessageIdentity, error) {
	key := u + ":" + r + ":" + c
	if old, ok := m.entries[key]; ok {
		if old.Fingerprint != v.Fingerprint {
			return old, ErrMessageConflict
		}
		return old, nil
	}
	m.entries[key] = v
	return v, nil
}

func (m *memoryIdentity) Accept(_ context.Context, u, r, c string, _ MessageIdentity) error {
	key := u + ":" + r + ":" + c
	v := m.entries[key]
	v.Accepted = true
	m.entries[key] = v
	return nil
}

func TestMessageRetryIdentity(t *testing.T) {
	store := &memoryIdentity{entries: map[string]MessageIdentity{}}
	pub := &publisherStub{err: errors.New("ambiguous publish timeout")}
	h := NewWSHandler(ws.NewHub(zerolog.Nop()), nil, pub, &membershipStub{allowed: true}, nil, zerolog.Nop(), WSHandlerOptions{Identities: store})
	defer h.Shutdown(context.Background())
	conn := ws.NewConnection("c", "alice", "Alice", "")
	payload := json.RawMessage(`{"msg_id":"key","room_id":"room","content":"hello"}`)
	send := func(p json.RawMessage) ServerMessage {
		h.handleSendMessage(conn, p)
		var reply ServerMessage
		if err := json.Unmarshal(<-conn.Send, &reply); err != nil {
			t.Fatal(err)
		}

		return reply
	}

	if send(payload).Type != "error" {
		t.Fatal("failed publish was acknowledged")
	}
	id := store.entries["alice:room:key"].ID
	pub.err = nil
	reply := send(payload)
	if reply.Type != "ack" || reply.Payload.(map[string]any)["message_id"] != id {
		t.Fatal("retry lost reserved ID")
	}
	if send(payload).Type != "ack" || pub.calls != 2 {
		t.Fatal("accepted retry republished")
	}
	if send(json.RawMessage(`{"msg_id":"key","room_id":"room","content":"different"}`)).Type != "error" {
		t.Fatal("conflicting retry accepted")
	}
	if pub.calls != 2 {
		t.Fatal("conflicting payload published")
	}
}
