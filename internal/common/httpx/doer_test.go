package httpx

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sony/gobreaker/v2"
)

func newServer(handler http.HandlerFunc) *httptest.Server {
	return httptest.NewServer(handler)
}

func TestDoer_RetriesOn5xxThenSucceeds(t *testing.T) {
	var calls atomic.Int32
	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	d := New(Config{Name: "t", MaxRetries: 3, PerAttemptTimeout: time.Second})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	resp, err := d.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: %d", resp.StatusCode)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("calls: want 3, got %d", got)
	}
}

func TestDoer_NoRetryOn4xx(t *testing.T) {
	var calls atomic.Int32
	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	})
	defer srv.Close()

	d := New(Config{Name: "t", MaxRetries: 3, PerAttemptTimeout: time.Second})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	resp, err := d.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: %d", resp.StatusCode)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("4xx must not retry: calls=%d", got)
	}
}

func TestDoer_RetriesOn429(t *testing.T) {
	var calls atomic.Int32
	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	d := New(Config{Name: "t", MaxRetries: 2, PerAttemptTimeout: time.Second})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	resp, err := d.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: %d", resp.StatusCode)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("calls: want 2, got %d", got)
	}
}

func TestDoer_BreakerOpensAfterConsecutiveFailures(t *testing.T) {
	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	defer srv.Close()

	// Each call is one breaker iteration; breaker trips at 3 consecutive fails.
	d := New(Config{
		Name:              "t",
		MaxRetries:        1,
		FailuresToOpen:    3,
		PerAttemptTimeout: time.Second,
		OpenDuration:      time.Hour,
	})

	for i := 0; i < 3; i++ {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
		_, err := d.Do(req)
		if err == nil {
			t.Fatalf("call %d: expected error", i)
		}
	}
	// Next call should be short-circuited by the breaker.
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	_, err := d.Do(req)
	if !errors.Is(err, ErrBreakerOpen) && !errors.Is(err, gobreaker.ErrOpenState) {
		t.Fatalf("want breaker-open error, got: %v", err)
	}
}

func TestDoer_RespectsContextCancellationDuringBackoff(t *testing.T) {
	var calls atomic.Int32
	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	defer srv.Close()

	d := New(Config{Name: "t", MaxRetries: 5, PerAttemptTimeout: time.Second})

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

	// Cancel shortly after the first attempt.
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	_, err := d.Do(req)
	if err == nil {
		t.Fatal("expected context error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}

func TestDoer_RewindsBodyOnRetry(t *testing.T) {
	var calls atomic.Int32
	var mu sync.Mutex
	var bodies [][]byte

	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, b)
		mu.Unlock()
		if calls.Add(1) < 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	d := New(Config{Name: "t", MaxRetries: 2, PerAttemptTimeout: time.Second})
	payload := []byte(`{"hello":"world"}`)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, bytes.NewReader(payload))

	resp, err := d.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("server saw %d bodies, want 2", len(bodies))
	}
	for i, b := range bodies {
		if !bytes.Equal(b, payload) {
			t.Fatalf("body[%d]: want %q, got %q", i, payload, b)
		}
	}
}

func TestDoer_PassesThroughSuccessImmediately(t *testing.T) {
	var calls atomic.Int32
	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	defer srv.Close()

	d := New(Config{Name: "t", MaxRetries: 3, PerAttemptTimeout: time.Second})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	resp, err := d.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()
	if got := calls.Load(); got != 1 {
		t.Fatalf("2xx must not retry: calls=%d", got)
	}
}

func TestDoer_ExhaustsRetriesReturnsError(t *testing.T) {
	var calls atomic.Int32
	srv := newServer(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	})
	defer srv.Close()

	d := New(Config{Name: "t", MaxRetries: 2, FailuresToOpen: 100, PerAttemptTimeout: time.Second})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	_, err := d.Do(req)
	if err == nil {
		t.Fatal("expected error after exhausting retries")
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("want 3 attempts (1 initial + 2 retries), got %d", got)
	}
}
