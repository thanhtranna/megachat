// Package httpx provides a resilient HTTP client wrapper: retries for
// transient errors plus a circuit breaker that short-circuits calls to an
// unhealthy dependency. Used for internal service-to-service traffic where
// blocking on a flapping backend would stall WebSocket handlers.
package httpx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/megachat/megachat/internal/common/tracing"
)

// Doer mirrors the subset of *http.Client used by our callers.
type Doer interface {
	Do(*http.Request) (*http.Response, error)
}

// Config tunes the resilient Doer. Fields with zero values use defaults
// documented alongside each field.
type Config struct {
	// Name labels the breaker for logs/state-change hooks. Defaults to "httpx".
	Name string

	// PerAttemptTimeout caps each individual HTTP attempt. Defaults to 500ms.
	PerAttemptTimeout time.Duration

	// MaxRetries is the number of retries after the initial attempt (so the
	// total number of attempts is MaxRetries+1). Defaults to 2.
	MaxRetries int

	// FailuresToOpen trips the breaker after this many consecutive failures.
	// Defaults to 5.
	FailuresToOpen uint32

	// OpenDuration is how long the breaker stays open before allowing a probe.
	// Defaults to 10s.
	OpenDuration time.Duration

	// OnStateChange is an optional hook invoked when the breaker changes state.
	OnStateChange func(name string, from, to gobreaker.State)
}

// ErrBreakerOpen is returned by Do when the circuit breaker is open. It wraps
// gobreaker.ErrOpenState so callers can use errors.Is.
var ErrBreakerOpen = gobreaker.ErrOpenState

type resilientDoer struct {
	inner      *http.Client
	cb         *gobreaker.CircuitBreaker[*http.Response]
	maxRetries int
}

// New returns a Doer that wraps each request with retries and a shared
// circuit breaker. Use one instance per logical dependency (e.g. one per
// backend service) so breaker state is scoped to that destination.
func New(cfg Config) Doer {
	if cfg.PerAttemptTimeout == 0 {
		cfg.PerAttemptTimeout = 500 * time.Millisecond
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 2
	}
	if cfg.FailuresToOpen == 0 {
		cfg.FailuresToOpen = 5
	}
	if cfg.OpenDuration == 0 {
		cfg.OpenDuration = 10 * time.Second
	}
	if cfg.Name == "" {
		cfg.Name = "httpx"
	}

	cb := gobreaker.NewCircuitBreaker[*http.Response](gobreaker.Settings{
		Name: cfg.Name,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return counts.ConsecutiveFailures >= cfg.FailuresToOpen
		},
		Timeout:       cfg.OpenDuration,
		OnStateChange: cfg.OnStateChange,
	})

	return &resilientDoer{
		inner:      &http.Client{Timeout: cfg.PerAttemptTimeout, Transport: tracing.Transport{}},
		cb:         cb,
		maxRetries: cfg.MaxRetries,
	}
}

// Do executes req with retry and breaker semantics. The request body must be
// rewindable (bytes.Reader, bytes.Buffer, or strings.Reader all satisfy this
// via http.NewRequest's automatic GetBody); requests with streaming bodies
// should not be retried and should not use this Doer.
func (r *resilientDoer) Do(req *http.Request) (*http.Response, error) {
	return r.cb.Execute(func() (*http.Response, error) {
		return r.doWithRetry(req)
	})
}

func (r *resilientDoer) doWithRetry(req *http.Request) (*http.Response, error) {
	var lastErr error
	for attempt := 0; attempt <= r.maxRetries; attempt++ {
		if attempt > 0 {
			if err := sleepWithContext(req.Context(), backoff(attempt)); err != nil {
				return nil, err
			}
			if err := rewindBody(req); err != nil {
				return nil, fmt.Errorf("rewind body: %w", err)
			}
		}

		resp, err := r.inner.Do(req)
		if err != nil {
			if req.Context().Err() != nil {
				return nil, req.Context().Err()
			}
			lastErr = err
			continue
		}
		if !shouldRetry(resp.StatusCode) {
			return resp, nil
		}
		// Retryable status — drain & close before next attempt.
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		lastErr = fmt.Errorf("server returned %d", resp.StatusCode)
	}
	if lastErr == nil {
		lastErr = errors.New("retries exhausted")
	}
	return nil, lastErr
}

// shouldRetry returns true for statuses where retrying is likely to help.
// 4xx except 429 indicate client-side problems and should not be retried.
func shouldRetry(status int) bool {
	if status == http.StatusTooManyRequests {
		return true
	}
	return status >= 500 && status <= 599
}

// backoff returns the wait duration before attempt N (N=1 is the first retry).
// Uses decorrelated jitter to avoid thundering herd.
func backoff(attempt int) time.Duration {
	base := 50 * time.Millisecond
	max := 500 * time.Millisecond
	d := base * (1 << (attempt - 1))
	if d > max {
		d = max
	}
	// Add up to ±25% jitter.
	jitter := time.Duration(rand.Int63n(int64(d) / 2))
	return d/2 + jitter
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// rewindBody resets req.Body to a fresh reader so a retry can resend the
// payload. http.NewRequestWithContext populates GetBody automatically for
// bytes.Reader, bytes.Buffer, and strings.Reader payloads.
func rewindBody(req *http.Request) error {
	if req.Body == nil || req.GetBody == nil {
		return nil
	}
	body, err := req.GetBody()
	if err != nil {
		return err
	}
	req.Body = body
	return nil
}
