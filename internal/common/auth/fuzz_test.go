package auth

import (
	"testing"
	"time"
)

func FuzzAccessToken(f *testing.F) {
	svc := NewService("fuzz-secret", time.Hour, time.Hour)
	pair, _ := svc.GenerateTokenPair("user", "name")
	f.Add(pair.AccessToken)
	f.Add(pair.RefreshToken)
	f.Add("garbage")
	f.Fuzz(func(t *testing.T, token string) {
		if len(token) > 8192 {
			return
		}
		claims, err := svc.ValidateToken(token)
		if err == nil && (claims.Subject != "access" || claims.UserID == "") {
			t.Fatal("accepted invalid identity")
		}
	})
}
