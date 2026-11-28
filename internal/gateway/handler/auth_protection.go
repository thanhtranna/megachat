package handler

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"time"
)

type AuthAttemptLimiter interface {
	Allow(context.Context, string, string) (time.Duration, error)
}

func (h *AuthHandler) WithProtection(limiter AuthAttemptLimiter, concurrency int, clientIP func(*http.Request) string) *AuthHandler {
	if concurrency < 1 {
		concurrency = 8
	}
	h.limiter = limiter
	h.bcryptSlots = make(chan struct{}, concurrency)
	h.clientIP = clientIP
	return h
}

func (h *AuthHandler) allowAttempt(w http.ResponseWriter, r *http.Request, scope, value string) bool {
	if h.limiter == nil {
		return true
	}

	if scope == "ip" {
		if h.clientIP != nil {
			value = h.clientIP(r)
		} else {
			value = r.RemoteAddr
			if host, _, err := net.SplitHostPort(value); err == nil {
				value = host
			}
		}
	}
	retry, err := h.limiter.Allow(r.Context(), scope, value)
	if err != nil {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "auth_unavailable", "authentication temporarily unavailable")
		return false
	}
	if retry > 0 {
		seconds := max(1, int((retry+time.Second-1)/time.Second))
		w.Header().Set("Retry-After", strconv.Itoa(seconds))
		writeError(w, http.StatusTooManyRequests, "auth_rate_limited", "too many authentication attempts")
		return false
	}

	return true
}

func (h *AuthHandler) reserveBcrypt(w http.ResponseWriter) (func(), bool) {
	if h.bcryptSlots == nil {
		return func() {}, true
	} // only package-local test handlers omit it
	select {
	case h.bcryptSlots <- struct{}{}:
		return func() { <-h.bcryptSlots }, true
	default:
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "auth_busy", "authentication temporarily busy")
		return nil, false
	}
}
