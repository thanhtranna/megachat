package handler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/megachat/megachat/internal/common/auth"
	"github.com/megachat/megachat/internal/gateway/ws"
	"github.com/rs/zerolog"
)

type membershipStub struct {
	allowed    bool
	err        error
	room, user string
	calls      int
}

func (m *membershipStub) CanAccess(_ context.Context, room, user string) (bool, error) {
	m.calls++
	m.room = room
	m.user = user
	return m.allowed, m.err
}

type publisherStub struct {
	calls int
	err   error
}

func (p *publisherStub) PublishMessage(context.Context, string, []byte) error {
	p.calls++
	return p.err
}

func TestWSRoomAuthorization(t *testing.T) {
	for _, kind := range []string{"join_room", "send_message", "typing"} {
		for _, tc := range []struct {
			name    string
			allowed bool
			err     error
		}{{"denied", false, nil}, {"unavailable", false, errors.New("down")}, {"allowed", true, nil}} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				hub := ws.NewHub(zerolog.Nop())
				conn := ws.NewConnection("c1", "u1", "Alice", "device")
				hub.Register(conn)
				defer hub.Unregister(conn)
				members := &membershipStub{allowed: tc.allowed, err: tc.err}
				pub := &publisherStub{}
				h := NewWSHandler(hub, auth.NewService("secret", time.Hour, time.Hour), pub, members, nil, zerolog.Nop(), WSHandlerOptions{})
				defer h.Shutdown(context.Background())
				h.handleMessage(conn, &ClientMessage{Type: kind, Payload: json.RawMessage(`{"room_id":"r1","content":"hello","active":true}`)})
				if members.room != "r1" || members.user != "u1" {
					t.Fatal("wrong authorization subject")
				}
				if !tc.allowed {
					if pub.calls != 0 || conn.Rooms["r1"] {
						t.Fatal("unauthorized operation succeeded")
					}
					var response ServerMessage
					select {
					case data := <-conn.Send:
						if err := json.Unmarshal(data, &response); err != nil {
							t.Fatal(err)
						}
						if response.Type != "error" {
							t.Fatal(response.Type)
						}
					default:
						t.Fatal("missing rejection")
					}
				} else if kind == "send_message" && pub.calls != 1 {
					t.Fatal("authorized message not published")
				}
			})
		}
	}
}

func TestWSLeaveOnlyUnsubscribes(t *testing.T) {
	hub := ws.NewHub(zerolog.Nop())
	conn := ws.NewConnection("c1", "u1", "Alice", "")
	hub.Register(conn)
	defer hub.Unregister(conn)
	members := &membershipStub{allowed: true}
	h := NewWSHandler(hub, nil, nil, members, nil, zerolog.Nop(), WSHandlerOptions{})
	defer h.Shutdown(context.Background())
	h.handleJoinRoom(conn, json.RawMessage(`{"room_id":"r1"}`))
	if !conn.Rooms["r1"] {
		t.Fatal("did not subscribe")
	}
	h.handleLeaveRoom(conn, json.RawMessage(`{"room_id":"r1"}`))
	if conn.Rooms["r1"] || members.calls != 1 {
		t.Fatal("leave must only remove local subscription")
	}
}

func TestWSSendDoesNotAckWhenPublisherUnavailable(t *testing.T) {
	for _, pub := range []MessagePublisher{nil, &publisherStub{err: errors.New("down")}} {
		conn := ws.NewConnection("c1", "u1", "Alice", "")
		h := NewWSHandler(ws.NewHub(zerolog.Nop()), nil, pub, &membershipStub{allowed: true}, nil, zerolog.Nop(), WSHandlerOptions{})
		h.handleSendMessage(conn, json.RawMessage(`{"room_id":"r1","content":"hello"}`))
		h.Shutdown(context.Background())
		var msg ServerMessage
		if err := json.Unmarshal(<-conn.Send, &msg); err != nil {
			t.Fatal(err)
		}
		if msg.Type != "error" {
			t.Fatal("false success ACK")
		}
	}
}
