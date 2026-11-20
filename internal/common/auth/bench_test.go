package auth

import (
	"testing"
	"time"
)

func newTestAuthService() *Service {
	return NewService("bench-secret-key-32bytes-padded!!", 24*time.Hour, 7*24*time.Hour)
}

func BenchmarkGenerateTokenPair(b *testing.B) {
	svc := newTestAuthService()
	b.ReportAllocs()
	for b.Loop() {
		_, _ = svc.GenerateTokenPair("user-12345", "benchuser")
	}
}

func BenchmarkValidateToken(b *testing.B) {
	svc := newTestAuthService()
	pair, err := svc.GenerateTokenPair("user-12345", "benchuser")
	if err != nil {
		b.Fatal(err)
	}
	token := pair.AccessToken
	for b.Loop() {
		_, _ = svc.ValidateToken(token)
	}
}

func BenchmarkValidateToken_Invalid(b *testing.B) {
	svc := newTestAuthService()
	for b.Loop() {
		_, _ = svc.ValidateToken("eyJhbGciOiJIUzI1NiJ9.invalid.payload")
	}
}

func BenchmarkValidateToken_Parallel(b *testing.B) {
	svc := newTestAuthService()
	pair, err := svc.GenerateTokenPair("user-12345", "benchuser")
	if err != nil {
		b.Fatal(err)
	}
	token := pair.AccessToken
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = svc.ValidateToken(token)
		}
	})
}

func BenchmarkGenerateAndValidate(b *testing.B) {
	svc := newTestAuthService()
	b.ReportAllocs()
	for b.Loop() {
		pair, _ := svc.GenerateTokenPair("user-12345", "benchuser")
		_, _ = svc.ValidateToken(pair.AccessToken)
	}
}
