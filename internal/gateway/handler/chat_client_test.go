package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/megachat/megachat/internal/common/intauth"
	"github.com/rs/zerolog"
)

func TestMembershipClientChecksAccess(t *testing.T) {
	for _, tc := range []struct {
		status           int
		allowed, wantErr bool
	}{{204, true, false}, {403, false, false}, {404, false, false}, {401, false, true}, {200, false, true}} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/internal/rooms/r1/members/u1" || r.Header.Get(intauth.HeaderName) != "secret" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				w.WriteHeader(tc.status)
			}))

			defer srv.Close()
			client := NewChatMembershipClient(srv.URL, "secret", zerolog.Nop())
			allowed, err := client.CanAccess(context.Background(), "r1", "u1")
			if allowed != tc.allowed || (err != nil) != tc.wantErr {
				t.Fatalf("got %v, %v", allowed, err)
			}
		})
	}
}
