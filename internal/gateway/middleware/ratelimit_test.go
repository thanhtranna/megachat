package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRateLimiter_AllowsUpToBurst(t *testing.T) {
	rl := NewRateLimiter(1, 5, nil) // 1 rps, burst 5

	for i := 0; i < 5; i++ {
		if !rl.Allow("ip-1") {
			t.Fatalf("call %d within burst should be allowed", i+1)
		}
	}
	if rl.Allow("ip-1") {
		t.Fatal("6th call exceeds burst and must be denied")
	}
}

func TestRateLimiter_IsolatesKeys(t *testing.T) {
	rl := NewRateLimiter(1, 2, nil)

	// Exhaust ip-1's burst.
	rl.Allow("ip-1")
	rl.Allow("ip-1")
	if rl.Allow("ip-1") {
		t.Fatal("ip-1 should be throttled")
	}
	// ip-2 has its own bucket and is unaffected.
	if !rl.Allow("ip-2") {
		t.Fatal("ip-2 should be allowed independently of ip-1")
	}
}

func TestRateLimiter_MiddlewareUsesRealIP(t *testing.T) {
	// burst=1 so the second request from the same IP is denied.
	rl := NewRateLimiter(1, 1, nil)
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := rl.Middleware(next)

	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("X-Real-IP", "1.2.3.4")

	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, req)
	if rr1.Code != http.StatusOK {
		t.Fatalf("first request: want 200, got %d", rr1.Code)
	}

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req)
	if rr2.Code != http.StatusTooManyRequests {
		t.Fatalf("second request: want 429, got %d", rr2.Code)
	}
	if rr2.Header().Get("Retry-After") == "" {
		t.Fatal("429 response must set Retry-After header")
	}
}

func TestRateLimiter_MiddlewareFallsBackToRemoteAddr(t *testing.T) {
	rl := NewRateLimiter(1, 1, nil)
	called := 0
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { called++ })
	h := rl.Middleware(next)

	req := httptest.NewRequest("GET", "/", nil)
	// No X-Real-IP / X-Forwarded-For → should use RemoteAddr.

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if called != 1 || rr.Code != http.StatusOK {
		t.Fatalf("first req: called=%d code=%d", called, rr.Code)
	}

	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req)
	if rr2.Code != http.StatusTooManyRequests {
		t.Fatalf("second req from same RemoteAddr should be denied, got %d", rr2.Code)
	}
}
