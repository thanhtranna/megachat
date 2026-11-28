package auth

import (
	"context"
	"sync"
	"testing"
	"time"
)

type memorySessions struct {
	mu   sync.Mutex
	rows map[string]Session
}

func (m *memorySessions) Create(_ context.Context, u string, s Session) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows[u+":"+s.ID] = s
	return nil
}
func (m *memorySessions) Active(_ context.Context, u, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.rows[u+":"+id]
	if !ok || s.ExpiresAt <= time.Now().Unix() {
		return ErrInvalidToken
	}
	return nil
}
func (m *memorySessions) Rotate(_ context.Context, u, id, old, next string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := u + ":" + id
	s, ok := m.rows[key]
	if !ok || s.RefreshID != old {
		delete(m.rows, key)
		return ErrInvalidToken
	}
	s.RefreshID = next
	m.rows[key] = s
	return nil
}
func (m *memorySessions) List(_ context.Context, u string) ([]Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []Session{}
	for k, s := range m.rows {
		if k == u+":"+s.ID {
			out = append(out, s)
		}
	}
	return out, nil
}
func (m *memorySessions) Revoke(_ context.Context, u, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.rows, u+":"+id)
	return nil
}
func TestSessionRotationReuseRevokesFamily(t *testing.T) {
	ctx := context.Background()
	svc := newSvc().WithSessions(&memorySessions{rows: map[string]Session{}})
	first, err := svc.NewSession(ctx, "alice", "Alice", "phone")
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.Refresh(ctx, first.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.ValidateToken(second.AccessToken); err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Refresh(ctx, first.RefreshToken); err == nil {
		t.Fatal("reused refresh accepted")
	}
	if _, err = svc.ValidateToken(second.AccessToken); err == nil {
		t.Fatal("reused family remained active")
	}
	if _, err = svc.Refresh(ctx, second.RefreshToken); err == nil {
		t.Fatal("revoked family refreshed")
	}
}
func TestSessionIsolationAndTokenTypes(t *testing.T) {
	ctx := context.Background()
	svc := newSvc().WithSessions(&memorySessions{rows: map[string]Session{}})
	a, _ := svc.NewSession(ctx, "alice", "Alice", "phone")
	b, _ := svc.NewSession(ctx, "alice", "Alice", "desktop")
	ac, _ := svc.ValidateToken(a.AccessToken)
	if _, err := svc.Refresh(ctx, a.AccessToken); err == nil {
		t.Fatal("access token used to refresh")
	}
	if _, err := svc.ValidateToken(a.RefreshToken); err == nil {
		t.Fatal("refresh token used for access")
	}
	if err := svc.Revoke(ctx, "bob", ac.SessionID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ValidateToken(a.AccessToken); err != nil {
		t.Fatal("other user revoked session")
	}
	func() {
		if err := svc.Revoke(ctx, "alice", ac.SessionID); err != nil {
			t.Fatal(err)
		}
	}()
	if _, err := svc.ValidateToken(a.AccessToken); err == nil {
		t.Fatal("logout did not revoke access")
	}
	if _, err := svc.ValidateToken(b.AccessToken); err != nil {
		t.Fatal("logout revoked another device")
	}
	sessions, err := svc.Sessions(ctx, "alice")
	if err != nil || len(sessions) != 1 || sessions[0].Device != "desktop" || sessions[0].RefreshID != "" {
		t.Fatalf("session list leaked or lost data: %+v %v", sessions, err)
	}
}
