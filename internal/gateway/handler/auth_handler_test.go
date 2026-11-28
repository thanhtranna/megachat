package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/rs/zerolog"
	"golang.org/x/crypto/bcrypt"

	"github.com/megachat/megachat/internal/common/auth"
)

type memoryUsers struct {
	mu    sync.Mutex
	users map[string]*userRecord
}

func (s *memoryUsers) Create(_ context.Context, u *userRecord) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.users[u.Username] != nil {
		return false, nil
	}
	s.users[u.Username] = u
	return true, nil
}
func (s *memoryUsers) FindByUsername(_ context.Context, name string) (*userRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if u := s.users[name]; u != nil {
		return u, nil
	}
	return nil, gocql.ErrNotFound
}
func testAuthHandler() (*AuthHandler, *memoryUsers) {
	users := &memoryUsers{users: map[string]*userRecord{}}
	return &AuthHandler{store: users, now: func() time.Time { return time.UnixMilli(1700000000000) }, auth: auth.NewService("secret", time.Hour, 24*time.Hour), bcrypt: bcrypt.MinCost, log: zerolog.Nop()}, users
}
func TestRegisterConcurrentIDsAndUsernameReservation(t *testing.T) {
	for _, sameName := range []bool{false, true} {
		t.Run(fmt.Sprint("same_name=", sameName), func(t *testing.T) {
			h, users := testAuthHandler()
			const count = 24
			codes := make(chan int, count)
			var wg sync.WaitGroup
			for i := 0; i < count; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					name := fmt.Sprintf("user-%d", i)
					if sameName {
						name = "alice"
					}
					body, _ := json.Marshal(registerRequest{Username: name, Password: "password123"})
					rec := httptest.NewRecorder()
					h.Register(rec, httptest.NewRequest("POST", "/register", bytes.NewReader(body)))
					codes <- rec.Code
				}(i)
			}
			wg.Wait()
			close(codes)
			created := 0
			for code := range codes {
				if code == 201 {
					created++
				} else if !sameName || code != 409 {
					t.Fatalf("unexpected status %d", code)
				}
			}
			want := count
			if sameName {
				want = 1
			}
			if created != want {
				t.Fatalf("created %d; want %d", created, want)
			}
			ids := map[string]bool{}
			for _, u := range users.users {
				if ids[u.ID] {
					t.Fatalf("duplicate account ID %s", u.ID)
				}
				ids[u.ID] = true
			}
		})
	}
}
func TestRegisterLoginPreservesPasswordWhitespace(t *testing.T) {
	h, _ := testAuthHandler()
	body := `{"username":"alice","password":" password123 "}`
	rec := httptest.NewRecorder()
	h.Register(rec, httptest.NewRequest("POST", "/register", bytes.NewBufferString(body)))
	if rec.Code != 201 {
		t.Fatal(rec.Code, rec.Body.String())
	}
	for _, tc := range []struct {
		password string
		code     int
	}{{" password123 ", 200}, {"password123", 401}, {"wrongpass", 401}} {
		data, _ := json.Marshal(loginRequest{Username: "alice", Password: tc.password})
		rec := httptest.NewRecorder()
		h.Login(rec, httptest.NewRequest("POST", "/login", bytes.NewReader(data)))
		if rec.Code != tc.code {
			t.Fatalf("status %d, want %d", rec.Code, tc.code)
		}
	}
}
func TestRegisterRejectsInvalidInput(t *testing.T) {
	h, _ := testAuthHandler()
	for _, body := range []string{`{`, `{"username":"x","password":"short"}`, `{"password":"longpassword"}`} {
		rec := httptest.NewRecorder()
		h.Register(rec, httptest.NewRequest(http.MethodPost, "/register", bytes.NewBufferString(body)))
		if rec.Code != 400 {
			t.Fatalf("%s: %d", body, rec.Code)
		}
	}
}

func (s *memoryUsers) Touch(context.Context, string) error { return nil }
