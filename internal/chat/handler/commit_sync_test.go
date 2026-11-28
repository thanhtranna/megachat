package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/chat/service"
	"github.com/megachat/megachat/internal/common/auth"
)

type commitSyncStub struct {
	err  error
	rows []*repository.Message
}

func (s commitSyncStub) Head(context.Context, string) (int64, error) { return 2, s.err }
func (s commitSyncStub) AfterSequence(context.Context, string, int64, int) ([]*repository.Message, int64, error) {
	return s.rows, 2, s.err
}

func (s commitSyncStub) After(context.Context, string, string, int) ([]*repository.Message, error) {
	return nil, nil
}

func (s commitSyncStub) GetMessage(context.Context, string, string) (*repository.Message, error) {
	return nil, nil
}

func (s commitSyncStub) Advance(context.Context, string, string, string, string) error { return nil }
func (s commitSyncStub) Receipts(context.Context, string) ([]repository.Receipt, error) {
	return nil, nil
}

func TestCommitSyncContract(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		err        error
		code       int
	}{
		{"commit", "/rooms/r1/sync?cursor=0", nil, 200},
		{"checkpoint", "/rooms/r1/checkpoint", nil, 200},
		{"expired", "/rooms/r1/sync?cursor=0", repository.ErrCursorExpired, 410},
		{"ahead", "/rooms/r1/sync?cursor=3", repository.ErrCursorAhead, 400},
		{"invalid", "/rooms/r1/sync?cursor=-1", nil, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authSvc := auth.NewService("test", time.Hour, time.Hour)
			token, _ := authSvc.GenerateTokenPair("u1", "user")
			rooms := newFakeRoomRepo()
			rooms.rooms["r1"] = &repository.Room{ID: "r1", MemberIDs: []string{"u1"}}
			svc := service.NewChatService(&fakeMsgRepo{}, rooms, nil, zerolog.Nop())
			mux := http.NewServeMux()
			NewChatHandler(svc, zerolog.Nop(), authSvc).WithSync(commitSyncStub{err: tc.err, rows: []*repository.Message{{ID: "late-id", Sequence: 2}}}).RegisterRoutes(mux)
			req := httptest.NewRequest("GET", tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+token.AccessToken)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.code {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			if tc.name == "commit" {
				var body map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if body["next_cursor"] != "2" || body["head_cursor"] != "2" {
					t.Fatal("cursor must be a committed decimal string", body)
				}
			}
		})
	}
}
