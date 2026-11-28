package handler

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/intauth"
	"github.com/megachat/megachat/internal/presence/service"
)

func newHandlerWithMux() (*PresenceHandler, *http.ServeMux, *service.PresenceService) {
	svc := service.NewPresenceService(zerolog.Nop(), 90*time.Second)
	h := NewPresenceHandler(svc, zerolog.Nop())
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return h, mux, svc
}

func TestPresenceHandler_UpdateAcceptsAndAppliesStatus(t *testing.T) {
	_, mux, svc := newHandlerWithMux()

	body := bytes.NewReader([]byte(`{"user_id":"u1","device_id":"d1","status":"online"}`))
	req := httptest.NewRequest("POST", "/presence/update", body)
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d (%s)", rr.Code, rr.Body.String())
	}
	var resp map[string]bool
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp["applied"] {
		t.Fatal("want applied=true in response")
	}
	if got := svc.GetStatus("u1"); got != "online" {
		t.Fatalf("service state: want online, got %q", got)
	}
}

func TestPresenceHandler_UpdateRejects400s(t *testing.T) {
	_, mux, _ := newHandlerWithMux()

	cases := []struct {
		name, body string
	}{
		{"malformed JSON", `{not json`},
		{"missing user_id", `{"status":"online"}`},
		{"missing status", `{"user_id":"u1"}`},
		{"invalid status", `{"user_id":"u1","status":"unknown"}`},
		{"blank user_id", `{"user_id":" ","status":"online"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/presence/update", bytes.NewReader([]byte(tc.body)))
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, req)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("want 400, got %d", rr.Code)
			}
		})
	}
}

func TestPresenceHandler_GetStatus(t *testing.T) {
	_, mux, svc := newHandlerWithMux()
	svc.UpdatePresence("u1", "d1", "away")

	req := httptest.NewRequest("GET", "/presence/u1", nil)
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("code: %d", rr.Code)
	}
	var resp map[string]string
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp["status"] != "away" {
		t.Fatalf("status: want away, got %q", resp["status"])
	}
}

func TestPresenceHandler_Bulk(t *testing.T) {
	_, mux, svc := newHandlerWithMux()
	svc.UpdatePresence("a", "d", "online")
	svc.UpdatePresence("b", "d", "dnd")

	body := bytes.NewReader([]byte(`{"user_ids":["a","b","c"]}`))
	req := httptest.NewRequest("POST", "/presence/bulk", body)
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("code: %d", rr.Code)
	}
	var resp []map[string]string
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp) != 3 {
		t.Fatalf("want 3 rows, got %d", len(resp))
	}
}

func TestPresenceHandler_Bulk_RejectsEmpty(t *testing.T) {
	_, mux, _ := newHandlerWithMux()
	req := httptest.NewRequest("POST", "/presence/bulk", bytes.NewReader([]byte(`{"user_ids":[]}`)))
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("want 400 for empty user_ids, got %d", rr.Code)
	}
}

func TestPresenceHandler_Stats(t *testing.T) {
	_, mux, svc := newHandlerWithMux()
	svc.UpdatePresence("u1", "d1", "online")

	req := httptest.NewRequest("GET", "/presence/stats", nil)
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("code: %d", rr.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if _, ok := resp["online_count"]; !ok {
		t.Fatal("stats missing online_count")
	}
}

func TestPresenceHandler_RouteAuth_RejectsWithoutToken(t *testing.T) {
	svc := service.NewPresenceService(zerolog.Nop(), 90*time.Second)
	h := NewPresenceHandler(svc, zerolog.Nop())
	mux := http.NewServeMux()
	h.RegisterRoutesWith(mux, intauth.Middleware("shared-secret"))

	body := bytes.NewReader([]byte(`{"user_id":"u1","status":"online"}`))
	req := httptest.NewRequest("POST", "/presence/update", body)
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("no token: want 401, got %d", rr.Code)
	}

	// Same request with the correct token — passes through.
	body = bytes.NewReader([]byte(`{"user_id":"u1","status":"online"}`))
	req = httptest.NewRequest("POST", "/presence/update", body)
	req.Header.Set(intauth.HeaderName, "shared-secret")
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("with token: want 200, got %d", rr.Code)
	}
}
