package auth

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/redis/go-redis/v9"
)

// SessionStore must atomically rotate tokens and revoke a family on reuse.
type SessionStore interface {
	Create(context.Context, string, Session) error
	Rotate(context.Context, string, string, string, string) error
	Active(context.Context, string, string) error
	List(context.Context, string) ([]Session, error)
	Revoke(context.Context, string, string) error
}
type Session struct {
	ID        string `json:"id"`
	Device    string `json:"device"`
	CreatedAt int64  `json:"created_at"`
	ExpiresAt int64  `json:"expires_at"`
	RefreshID string `json:"refresh_id,omitempty"`
}

func (s *Service) WithSessions(store SessionStore) *Service { s.sessions = store; return s }
func (s *Service) NewSession(ctx context.Context, uid, name, device string) (*TokenPair, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	sid := ""
	if s.sessions != nil {
		sid = ulid.MustNew(ulid.Timestamp(time.Now()), rand.Reader).String()
	}
	pair, err := s.signPair(uid, name, sid)
	if err != nil || s.sessions == nil {
		return pair, err
	}
	c, err := s.parseToken(pair.RefreshToken, "refresh")
	if err != nil {
		return nil, err
	}
	err = s.sessions.Create(ctx, uid, Session{ID: sid, Device: device, CreatedAt: time.Now().Unix(), ExpiresAt: c.ExpiresAt.Unix(), RefreshID: c.ID})
	if err != nil {
		return nil, err
	}
	return pair, nil
}
func (s *Service) Refresh(ctx context.Context, token string) (*TokenPair, error) {
	if s.sessions == nil {
		return nil, ErrInvalidToken
	}
	c, err := s.parseToken(token, "refresh")
	if err != nil || c.SessionID == "" {
		return nil, ErrInvalidToken
	}
	pair, err := s.signPair(c.UserID, c.Username, c.SessionID)
	if err != nil {
		return nil, err
	}
	next, err := s.parseToken(pair.RefreshToken, "refresh")
	if err != nil {
		return nil, err
	}
	if err = s.sessions.Rotate(ctx, c.UserID, c.SessionID, c.ID, next.ID); err != nil {
		return nil, err
	}
	return pair, nil
}
func (s *Service) Sessions(ctx context.Context, uid string) ([]Session, error) {
	if s.sessions == nil {
		return nil, ErrInvalidToken
	}
	sessions, err := s.sessions.List(ctx, uid)
	for i := range sessions {
		sessions[i].RefreshID = ""
	}
	return sessions, err
}
func (s *Service) Revoke(ctx context.Context, uid, sid string) error {
	if s.sessions == nil || sid == "" {
		return ErrInvalidToken
	}
	return s.sessions.Revoke(ctx, uid, sid)
}

type RedisSessions struct{ Client redis.UniversalClient }

func sessionKey(uid string) string { return "auth:sessions:{" + uid + "}" }
func (r RedisSessions) Create(ctx context.Context, uid string, session Session) error {
	data, err := json.Marshal(session)
	if err != nil {
		return err
	}
	// Bound retained device sessions; expired entries are removed atomically.
	return r.Client.Eval(ctx, `
 local all = redis.call('HGETALL', KEYS[1])
 for i=1,#all,2 do
  local s=cjson.decode(all[i+1])
  if s.expires_at <= tonumber(ARGV[3]) then redis.call('HDEL',KEYS[1],all[i]) end
 end
 if redis.call('HLEN',KEYS[1]) >= 100 then return redis.error_reply('session limit reached') end
 redis.call('HSET',KEYS[1],ARGV[1],ARGV[2])
 local ttl=tonumber(ARGV[4])-tonumber(ARGV[3])
 if redis.call('TTL',KEYS[1]) < ttl then redis.call('EXPIRE',KEYS[1],ttl) end
 return 1`, []string{sessionKey(uid)}, session.ID, string(data), time.Now().Unix(), session.ExpiresAt).Err()
}
func (r RedisSessions) Rotate(ctx context.Context, uid, sid, old, next string) error {
	n, err := r.Client.Eval(ctx, `
 local raw=redis.call('HGET',KEYS[1],ARGV[1])
 if not raw then return 0 end
 local s=cjson.decode(raw)
 if s.expires_at <= tonumber(ARGV[4]) or s.refresh_id ~= ARGV[2] then
  redis.call('HDEL',KEYS[1],ARGV[1]); return 0
 end
 s.refresh_id=ARGV[3]
 redis.call('HSET',KEYS[1],ARGV[1],cjson.encode(s))
 return 1`, []string{sessionKey(uid)}, sid, old, next, time.Now().Unix()).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrInvalidToken
	}
	return nil
}
func (r RedisSessions) Active(ctx context.Context, uid, sid string) error {
	raw, err := r.Client.HGet(ctx, sessionKey(uid), sid).Result()
	if err == redis.Nil {
		return ErrInvalidToken
	}
	if err != nil {
		return err
	}
	var s Session
	if json.Unmarshal([]byte(raw), &s) != nil || s.ExpiresAt <= time.Now().Unix() {
		return ErrInvalidToken
	}
	return nil
}
func (r RedisSessions) List(ctx context.Context, uid string) ([]Session, error) {
	all, err := r.Client.HGetAll(ctx, sessionKey(uid)).Result()
	if err != nil {
		return nil, err
	}
	out := []Session{}
	for _, raw := range all {
		var s Session
		if json.Unmarshal([]byte(raw), &s) == nil && s.ExpiresAt > time.Now().Unix() {
			out = append(out, s)
		}
	}
	return out, nil
}
func (r RedisSessions) Revoke(ctx context.Context, uid, sid string) error {
	return r.Client.HDel(ctx, sessionKey(uid), sid).Err()
}
