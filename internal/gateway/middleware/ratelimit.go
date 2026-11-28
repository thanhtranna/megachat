package middleware

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// RateLimiter implements a sharded token bucket rate limiter.
// Designed for 500K RPS with minimal lock contention.
type RateLimiter struct {
	shards          [256]*rlShard
	rate            float64
	burst           int
	cleanupInterval time.Duration
	trustedProxies  []*net.IPNet // empty = trust nothing; X-Forwarded-For ignored unless RemoteAddr is in this set
}

type rlShard struct {
	mu      sync.Mutex
	buckets map[string]*tokenBucket
}

type tokenBucket struct {
	tokens   float64
	lastTime time.Time
}

func NewRateLimiter(rps, burst int, trustedProxies []string) *RateLimiter {
	rl := &RateLimiter{
		rate:            float64(rps),
		burst:           burst,
		cleanupInterval: 5 * time.Minute,
		trustedProxies:  parseCIDRs(trustedProxies),
	}
	for i := range rl.shards {
		rl.shards[i] = &rlShard{
			buckets: make(map[string]*tokenBucket, 1024),
		}
	}

	go rl.cleanup()
	return rl
}

func (rl *RateLimiter) shardFor(key string) *rlShard {
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}

	return rl.shards[h&255]
}

func (rl *RateLimiter) Allow(key string) bool {
	s := rl.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	b, ok := s.buckets[key]
	if !ok {
		s.buckets[key] = &tokenBucket{
			tokens:   float64(rl.burst) - 1,
			lastTime: now,
		}
		return true
	}

	elapsed := now.Sub(b.lastTime).Seconds()
	b.tokens += elapsed * rl.rate
	if b.tokens > float64(rl.burst) {
		b.tokens = float64(rl.burst)
	}
	b.lastTime = now

	if b.tokens < 1 {
		return false
	}

	b.tokens--
	return true
}

func (rl *RateLimiter) cleanup() {
	for {
		time.Sleep(rl.cleanupInterval)
		cutoff := time.Now().Add(-10 * time.Minute)
		for _, s := range rl.shards {
			s.mu.Lock()
			for k, b := range s.buckets {
				if b.lastTime.Before(cutoff) {
					delete(s.buckets, k)
				}
			}
			s.mu.Unlock()
		}
	}
}

// Middleware wraps an HTTP handler with rate limiting.
//
// Client identification: when the immediate peer (RemoteAddr) is in
// trustedProxies, we honor X-Forwarded-For / X-Real-IP. Otherwise the headers
// are ignored — preventing arbitrary clients from spoofing their key.
func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := rl.clientKey(r)
		if !rl.Allow(key) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (rl *RateLimiter) clientKey(r *http.Request) string {
	peer := remoteIP(r.RemoteAddr)
	if peer != nil && rl.peerIsTrusted(peer) {
		// rightmost X-Forwarded-For hop is the one our trusted proxy added.
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			parts := strings.Split(xff, ",")
			if last := strings.TrimSpace(parts[len(parts)-1]); last != "" {
				if ip := net.ParseIP(last); ip != nil {
					return ip.String()
				}
			}
		}

		if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
			if ip := net.ParseIP(xri); ip != nil {
				return ip.String()
			}
		}
	}
	if peer != nil {
		return peer.String()
	}

	return r.RemoteAddr
}

func (rl *RateLimiter) peerIsTrusted(ip net.IP) bool {
	for _, n := range rl.trustedProxies {
		if n.Contains(ip) {
			return true
		}
	}

	return false
}

func remoteIP(remoteAddr string) net.IP {
	if host, _, err := net.SplitHostPort(remoteAddr); err == nil {
		return net.ParseIP(host)
	}

	return net.ParseIP(remoteAddr)
}

func parseCIDRs(raw []string) []*net.IPNet {
	out := make([]*net.IPNet, 0, len(raw))
	for _, s := range raw {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}

		if !strings.Contains(s, "/") {
			if ip := net.ParseIP(s); ip != nil {
				if ip.To4() != nil {
					s += "/32"
				} else {
					s += "/128"
				}
			}
		}

		if _, n, err := net.ParseCIDR(s); err == nil {
			out = append(out, n)
		}
	}

	return out
}
