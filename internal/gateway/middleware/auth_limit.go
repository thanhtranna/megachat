package middleware

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisAuthLimiter uses independent single-key scripts, compatible with Redis Cluster.
// IP is charged before account validation, so rotating usernames cannot bypass it.
type RedisAuthLimiter struct {
	Client                redis.UniversalClient
	IPLimit, AccountLimit int
	Window                time.Duration
}

func (l RedisAuthLimiter) Allow(ctx context.Context, scope, value string) (time.Duration, error) {
	limit := l.AccountLimit
	if scope == "ip" {
		limit = l.IPLimit
	}
	if limit < 1 {
		if scope == "ip" {
			limit = 60
		} else {
			limit = 10
		}
	}
	window := l.Window
	if window <= 0 {
		window = time.Minute
	}
	digest := sha256.Sum256([]byte(value))
	key := fmt.Sprintf("auth:rate:%s:%x", scope, digest)
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	wait, err := l.Client.Eval(ctx, `local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('PEXPIRE',KEYS[1],ARGV[1]) end; local ttl=redis.call('PTTL',KEYS[1]); if ttl<0 then redis.call('PEXPIRE',KEYS[1],ARGV[1]);ttl=tonumber(ARGV[1]) end; if n>tonumber(ARGV[2]) then return ttl end; return 0`, []string{key}, window.Milliseconds(), limit).Int64()
	return time.Duration(wait) * time.Millisecond, err
}

// ClientKey shares the gateway's configured trusted-proxy boundary.
func (rl *RateLimiter) ClientKey(r *http.Request) string { return rl.clientKey(r) }
