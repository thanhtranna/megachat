package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestAccessMiddleware(t *testing.T) {
	s := newSvc()
	pair, _ := s.GenerateTokenPair("alice", "Alice")
	for _, tc := range []struct {
		header string
		code   int
	}{{"", 401}, {"Bearer bad", 401}, {"Bearer " + pair.RefreshToken, 401}, {"Bearer " + pair.AccessToken, 204}} {
		called := false
		handler := s.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			if ClaimsFromContext(r.Context()).UserID != "alice" {
				t.Error("wrong identity")
			}
			w.WriteHeader(204)
		}))
		req := httptest.NewRequest("GET", "/", nil)
		req.Header.Set("Authorization", tc.header)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != tc.code || called != (tc.code == 204) {
			t.Fatalf("status %d called %v", rec.Code, called)
		}
	}
}
func TestValidateTokenRequiresIssuerPurposeExpiryAndUser(t *testing.T) {
	for _, field := range []string{"issuer", "subject", "expiry", "user", "algorithm"} {
		t.Run(field, func(t *testing.T) {
			claims := Claims{UserID: "u1", RegisteredClaims: jwt.RegisteredClaims{Issuer: "megachat", Subject: "access", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}}
			method := jwt.SigningMethodHS256
			switch field {
			case "issuer":
				claims.Issuer = "other"
			case "subject":
				claims.Subject = ""
			case "expiry":
				claims.ExpiresAt = nil
			case "user":
				claims.UserID = ""
			case "algorithm":
				method = jwt.SigningMethodHS384
			}
			token, err := jwt.NewWithClaims(method, claims).SignedString([]byte("test-secret"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := newSvc().ValidateToken(token); err == nil {
				t.Fatal("invalid claims accepted")
			}
		})
	}
}
