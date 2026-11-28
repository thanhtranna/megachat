package handler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestPayloadValidation(t *testing.T) {
	cases := []struct {
		name    string
		payload interface{ Validate() error }
		valid   bool
	}{
		{"register valid", &registerRequest{Username: " alice ", Password: "password"}, true},
		{"register short password", &registerRequest{Username: "alice", Password: "short"}, false},
		{"register long password", &registerRequest{Username: "alice", Password: strings.Repeat("a", 73)}, false},
		{"login valid", &loginRequest{Username: "alice", Password: "secret"}, true},
		{"login blank username", &loginRequest{Username: "  ", Password: "secret"}, false},
		{"refresh blank", refreshRequest{Token: "  "}, false},
		{"refresh valid", refreshRequest{Token: "token"}, true},
		{"message valid", SendMessagePayload{RoomID: "room", Content: "hi"}, true},
		{"message blank content", SendMessagePayload{RoomID: "room", Content: "  "}, false},
		{"message long id", SendMessagePayload{RoomID: "room", Content: "hi", MsgID: strings.Repeat("a", 129)}, false},
		{"room blank", RoomPayload{RoomID: " "}, false},
		{"typing valid", TypingPayload{RoomID: "room"}, true},
		{"typing blank", TypingPayload{}, false},
		{"ping valid", ClientMessage{Type: "ping"}, true},
		{"unknown envelope", ClientMessage{Type: "unknown"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.payload.Validate(); (err == nil) != tc.valid {
				t.Fatalf("Validate() = %v, want valid=%v", err, tc.valid)
			}
		})
	}
}

func TestRefreshRejectsMissingTokenBeforeService(t *testing.T) {
	mux := http.NewServeMux()
	RegisterSessionRoutes(mux, nil)
	for _, body := range []string{`{}`, `null`, `{"refresh_token":" "}`} {
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/v1/auth/refresh", strings.NewReader(body)))
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("body %s: status = %d, want 400", body, rr.Code)
		}
	}
}
