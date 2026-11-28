package handler

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/push/service"
)

func newMux(workers int) (*http.ServeMux, *service.PushService) {
	svc := service.NewPushService(workers, zerolog.Nop())
	h := NewPushHandler(svc, zerolog.Nop())
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux, svc
}

func TestPushHandler_Deliver_Accepts(t *testing.T) {
	mux, _ := newMux(2)

	payload := DeliverRequest{
		MessageID:    "m1",
		RoomID:       "r1",
		SenderID:     "u1",
		RecipientIDs: []string{"u2"},
		Content:      json.RawMessage(`{"text":"hi"}`),
	}
	body, _ := json.Marshal(payload)

	req := httptest.NewRequest("POST", "/push/deliver", bytes.NewReader(body))
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("code: want 200, got %d (%s)", rr.Code, rr.Body.String())
	}
	var resp map[string]bool
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp["accepted"] {
		t.Fatal("accepted should be true")
	}
}

func TestPushHandler_Deliver_400OnBadPayload(t *testing.T) {
	mux, _ := newMux(2)

	cases := []string{
		`{not json`,
		`{"msg_id":"m","room_id":"r","recipient_ids":[" "]}`,
		`{"msg_id":"m","room_id":"r","recipient_ids":["u"],"priority":"unknown"}`,
		`{"room_id":"r","recipient_ids":["u"]}`,               // missing message_id
		`{"message_id":"m","recipient_ids":["u"]}`,            // missing room_id
		`{"message_id":"m","room_id":"r","recipient_ids":[]}`, // empty recipients
	}
	for _, body := range cases {
		req := httptest.NewRequest("POST", "/push/deliver", bytes.NewReader([]byte(body)))
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("body %q: want 400, got %d", body, rr.Code)
		}
	}
}

func TestPushHandler_Stats(t *testing.T) {
	mux, _ := newMux(2)
	req := httptest.NewRequest("GET", "/push/stats", nil)
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("code: %d", rr.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if _, ok := resp["workers"]; !ok {
		t.Fatal("stats missing workers field")
	}
}
