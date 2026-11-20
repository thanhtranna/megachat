package auth

import (
	"strings"
	"testing"
	"time"
)

func newSvc() *Service {
	return NewService("test-secret", 15*time.Minute, 24*time.Hour)
}

func TestGenerateValidateRoundTrip(t *testing.T) {
	s := newSvc()
	pair, err := s.GenerateTokenPair("user-1", "alice")
	if err != nil {
		t.Fatalf("GenerateTokenPair: %v", err)
	}
	if pair.AccessToken == "" || pair.RefreshToken == "" {
		t.Fatal("empty tokens in pair")
	}
	if pair.AccessToken == pair.RefreshToken {
		t.Fatal("access and refresh tokens must differ")
	}

	claims, err := s.ValidateToken(pair.AccessToken)
	if err != nil {
		t.Fatalf("ValidateToken: %v", err)
	}
	if claims.UserID != "user-1" {
		t.Fatalf("UserID: want user-1, got %q", claims.UserID)
	}
	if claims.Username != "alice" {
		t.Fatalf("Username: want alice, got %q", claims.Username)
	}
}

func TestValidateToken_RejectsWrongSecret(t *testing.T) {
	signer := newSvc()
	pair, _ := signer.GenerateTokenPair("u1", "u1")

	verifier := NewService("different-secret", 15*time.Minute, 24*time.Hour)
	if _, err := verifier.ValidateToken(pair.AccessToken); err == nil {
		t.Fatal("expected ErrInvalidToken for token signed by a different secret")
	}
}

func TestValidateToken_RejectsTampered(t *testing.T) {
	s := newSvc()
	pair, _ := s.GenerateTokenPair("u1", "u1")

	// Flip the last segment (signature) → token invalid.
	parts := strings.Split(pair.AccessToken, ".")
	if len(parts) != 3 {
		t.Fatalf("JWT should have 3 segments, got %d", len(parts))
	}
	tampered := parts[0] + "." + parts[1] + ".ZZZZZ"
	if _, err := s.ValidateToken(tampered); err == nil {
		t.Fatal("tampered token should be rejected")
	}
}

func TestValidateToken_RejectsExpired(t *testing.T) {
	// Access-token expiry is negative — any token we mint is already expired.
	s := NewService("test-secret", -time.Minute, 24*time.Hour)
	pair, _ := s.GenerateTokenPair("u1", "u1")

	if _, err := s.ValidateToken(pair.AccessToken); err == nil {
		t.Fatal("expired token should be rejected")
	}
}

func TestValidateToken_RejectsMalformed(t *testing.T) {
	s := newSvc()
	if _, err := s.ValidateToken(""); err == nil {
		t.Fatal("empty token should be rejected")
	}
	if _, err := s.ValidateToken("not-a-jwt"); err == nil {
		t.Fatal("non-JWT string should be rejected")
	}
}

func TestValidateTokenRejectsRefreshToken(t *testing.T) {
	s := newSvc()
	pair, err := s.GenerateTokenPair("u1", "alice")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ValidateToken(pair.RefreshToken); err == nil {
		t.Fatal("refresh token accepted as access token")
	}
}
