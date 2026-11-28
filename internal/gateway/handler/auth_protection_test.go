package handler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type attemptStub struct {
	wait           time.Duration
	err            error
	scopes, values []string
}

func (s *attemptStub) Allow(_ context.Context, scope, value string) (time.Duration, error) {
	s.scopes = append(s.scopes, scope)
	s.values = append(s.values, value)
	return s.wait, s.err
}

func TestAuthProtection(t *testing.T) {
	for _, tc := range []struct {
		wait   time.Duration
		err    error
		status int
	}{{time.Second + 1, nil, 429}, {0, errors.New("offline"), 503}} {
		stub := &attemptStub{wait: tc.wait, err: tc.err}
		h, _ := testAuthHandler()
		h.WithProtection(stub, 1, func(*http.Request) string { return "trusted-ip" })
		w := httptest.NewRecorder()
		h.Login(w, httptest.NewRequest("POST", "/", strings.NewReader(`{}`)))
		if w.Code != tc.status || w.Header().Get("Retry-After") == "" || stub.values[0] != "trusted-ip" {
			t.Fatalf("%d %v", w.Code, stub.values)
		}
	}

	h, _ := testAuthHandler()
	h.WithProtection(nil, 1, nil)
	release, ok := h.reserveBcrypt(httptest.NewRecorder())
	if !ok {
		t.Fatal("first slot refused")
	}

	w := httptest.NewRecorder()
	if _, ok = h.reserveBcrypt(w); ok || w.Code != 503 {
		t.Fatal("concurrency unbounded")
	}

	release()
	release, ok = h.reserveBcrypt(httptest.NewRecorder())
	if !ok {
		t.Fatal("slot leaked")
	}

	release()
}
