package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/intauth"
)

type presenceCall struct {
	method  string
	path    string
	body    map[string]string
	authHdr string
}

func newPresenceStub(t *testing.T, respondStatus int) (*httptest.Server, *atomic.Pointer[presenceCall]) {
	t.Helper()
	last := &atomic.Pointer[presenceCall]{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		pc := &presenceCall{
			method:  r.Method,
			path:    r.URL.Path,
			authHdr: r.Header.Get(intauth.HeaderName),
		}
		_ = json.Unmarshal(body, &pc.body)
		last.Store(pc)
		w.WriteHeader(respondStatus)
	}))
	t.Cleanup(srv.Close)
	return srv, last
}

func TestPresenceClient_SetStatus_PostsExpectedPayload(t *testing.T) {
	srv, last := newPresenceStub(t, http.StatusOK)
	c := NewPresenceClient(srv.URL, "", zerolog.Nop())

	if err := c.SetStatus(context.Background(), "user-1", "dev-abc", "online"); err != nil {
		t.Fatalf("SetStatus: %v", err)
	}

	rec := last.Load()
	if rec == nil {
		t.Fatal("server never saw request")
	}
	if rec.method != http.MethodPost {
		t.Fatalf("method: want POST, got %s", rec.method)
	}
	if rec.path != "/presence/update" {
		t.Fatalf("path: want /presence/update, got %q", rec.path)
	}
	wantBody := map[string]string{"user_id": "user-1", "device_id": "dev-abc", "status": "online"}
	for k, v := range wantBody {
		if rec.body[k] != v {
			t.Fatalf("body[%s]: want %q, got %q", k, v, rec.body[k])
		}
	}
}

func TestPresenceClient_SetStatus_4xxReturnsError(t *testing.T) {
	srv, _ := newPresenceStub(t, http.StatusBadRequest)
	c := NewPresenceClient(srv.URL, "", zerolog.Nop())

	if err := c.SetStatus(context.Background(), "u", "d", "online"); err == nil {
		t.Fatal("expected error for 400 response")
	}
}

func TestPresenceClient_SetStatus_RespectsCancelledContext(t *testing.T) {
	srv, _ := newPresenceStub(t, http.StatusOK)
	c := NewPresenceClient(srv.URL, "", zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.SetStatus(ctx, "u", "d", "online"); err == nil {
		t.Fatal("expected context-cancelled error")
	}
}

func TestPresenceClient_SendsAuthTokenWhenConfigured(t *testing.T) {
	srv, last := newPresenceStub(t, http.StatusOK)
	c := NewPresenceClient(srv.URL, "token-abc", zerolog.Nop())

	if err := c.SetStatus(context.Background(), "u", "d", "online"); err != nil {
		t.Fatalf("SetStatus: %v", err)
	}
	if got := last.Load().authHdr; got != "token-abc" {
		t.Fatalf("%s header: want token-abc, got %q", intauth.HeaderName, got)
	}
}
