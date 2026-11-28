package handler

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/megachat/megachat/internal/gateway/ws"
	"github.com/rs/zerolog"
)

func FuzzSendPayload(f *testing.F) {
	f.Add([]byte(`{"room_id":"r","content":"hello"}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`{`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 65536 {
			return
		}
		hub := ws.NewHub(zerolog.Nop())
		pub := &publisherStub{}
		h := NewWSHandler(hub, nil, pub, &membershipStub{allowed: false}, nil, zerolog.Nop(), WSHandlerOptions{})
		defer h.Shutdown(context.Background())
		c := ws.NewConnection("c", "u", "name", "")
		h.handleSendMessage(c, json.RawMessage(data))
		if pub.calls != 0 {
			t.Fatal("unauthorized payload published")
		}
	})
}
