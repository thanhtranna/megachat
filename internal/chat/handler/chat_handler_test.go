package handler

import (
	"bytes"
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
	"github.com/megachat/megachat/internal/common/intauth"
)

// ── fakes ─────────────────────────────────────────────────────────────────────

type fakeMsgRepo struct {
	history []*repository.Message
}

func (f *fakeMsgRepo) SaveMessage(_ context.Context, _ *repository.Message) error { return nil }
func (f *fakeMsgRepo) GetHistory(_ context.Context, _, _ string, _ int) ([]*repository.Message, error) {
	return f.history, nil
}
func (f *fakeMsgRepo) GetMessage(_ context.Context, _, _ string) (*repository.Message, error) {
	return nil, nil
}

type fakeRoomRepo struct {
	rooms     map[string]*repository.Room
	mutations int
}

func newFakeRoomRepo() *fakeRoomRepo { return &fakeRoomRepo{rooms: map[string]*repository.Room{}} }

func (f *fakeRoomRepo) CreateRoom(_ context.Context, r *repository.Room) error {
	f.rooms[r.ID] = r
	return nil
}
func (f *fakeRoomRepo) GetRoom(_ context.Context, id string) (*repository.Room, error) {
	return f.rooms[id], nil
}
func (f *fakeRoomRepo) GetUserRooms(_ context.Context, _ string) ([]*repository.Room, error) {
	return nil, nil
}
func (f *fakeRoomRepo) AddMember(_ context.Context, _, _ string) error    { f.mutations++; return nil }
func (f *fakeRoomRepo) RemoveMember(_ context.Context, _, _ string) error { f.mutations++; return nil }

func TestChatRoutesAuthorizeCaller(t *testing.T) {
	authSvc := auth.NewService("secret", time.Hour, 24*time.Hour)
	for _, tc := range []struct {
		method, path, user string
		status             int
	}{
		{"GET", "/rooms/r1/messages", "", 401},
		{"GET", "/rooms/r1/messages", "outsider", 403},
		{"GET", "/rooms/r1/messages", "member", 200},
		{"GET", "/rooms/r1", "outsider", 403},
		{"GET", "/rooms/r1", "member", 200},
		{"POST", "/rooms/r1/members/outsider", "outsider", 403},
		{"POST", "/rooms/r1/members/new", "member", 403},
		{"POST", "/rooms/r1/members/new", "owner", 204},
		{"DELETE", "/rooms/r1/members/member", "member", 403},
		{"DELETE", "/rooms/r1/members/member", "owner", 204},
	} {
		t.Run(tc.method+tc.path+tc.user, func(t *testing.T) {
			rooms := newFakeRoomRepo()
			rooms.rooms["r1"] = &repository.Room{ID: "r1", CreatedBy: "owner", MemberIDs: []string{"owner", "member"}}
			h := NewChatHandler(service.NewChatService(&fakeMsgRepo{}, rooms, nil, zerolog.Nop()), zerolog.Nop(), authSvc)
			mux := http.NewServeMux()
			h.RegisterRoutesWith(mux, intauth.Middleware("internal-secret"))
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.user != "" {
				pair, _ := authSvc.GenerateTokenPair(tc.user, tc.user)
				req.Header.Set("Authorization", "Bearer "+pair.AccessToken)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			if tc.status == 403 && rooms.mutations != 0 {
				t.Fatal("unauthorized mutation")
			}
		})
	}
}
func TestCreateRoomUsesVerifiedCreator(t *testing.T) {
	a := auth.NewService("secret", time.Hour, 24*time.Hour)
	pair, _ := a.GenerateTokenPair("alice", "Alice")
	rooms := newFakeRoomRepo()
	h := NewChatHandler(service.NewChatService(&fakeMsgRepo{}, rooms, nil, zerolog.Nop()), zerolog.Nop(), a)
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	req := httptest.NewRequest("POST", "/rooms", bytes.NewBufferString(`{"name":"test","created_by":"victim","member_ids":["bob"]}`))
	req.Header.Set("Authorization", "Bearer "+pair.AccessToken)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != 201 {
		t.Fatal(rec.Code, rec.Body.String())
	}
	var room repository.Room
	if err := json.Unmarshal(rec.Body.Bytes(), &room); err != nil {
		t.Fatal(err)
	}
	if room.CreatedBy != "alice" {
		t.Fatal("creator spoofed")
	}
}
func TestInternalMembershipRouteRequiresSecret(t *testing.T) {
	a := auth.NewService("secret", time.Hour, 24*time.Hour)
	rooms := newFakeRoomRepo()
	rooms.rooms["r1"] = &repository.Room{ID: "r1", MemberIDs: []string{"member"}}
	h := NewChatHandler(service.NewChatService(&fakeMsgRepo{}, rooms, nil, zerolog.Nop()), zerolog.Nop(), a)
	mux := http.NewServeMux()
	h.RegisterRoutesWith(mux, intauth.Middleware("internal-secret"))
	for _, tc := range []struct {
		user, secret string
		status       int
	}{{"member", "", 401}, {"member", "internal-secret", 204}, {"outsider", "internal-secret", 403}} {
		req := httptest.NewRequest("GET", "/internal/rooms/r1/members/"+tc.user, nil)
		req.Header.Set(intauth.HeaderName, tc.secret)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("got %d", rec.Code)
		}
	}
}
