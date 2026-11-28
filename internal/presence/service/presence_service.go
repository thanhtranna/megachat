package service

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/metrics"
)

// PresenceService manages user presence state.
//
// Architecture:
//   - Hot path: in-memory LWW map for sub-ms reads
//   - Persistence: Redis TTL keys (presence:user:{id}, TTL = heartbeatTimeout)
//   - Cross-pod sync: NATS core subject "presence.update.{user_id}" (LWW merge)
//
// For 50M users with ~10% online at peak:
//   - In-memory: 5M entries × ~200 bytes ≈ 1 GB per pod
//   - Redis: ~6 MB for 50M bit-addressable online flags + TTL keys
//
// This Go service provides the coordination layer: HTTP/gRPC API for other
// services, Redis persistence for restarts, and NATS gossip for pod parity.
type PresenceService struct {
	shards [256]*presenceShard

	heartbeatTimeout time.Duration
	serverID         string
	log              zerolog.Logger

	// Optional integrations (nil-safe)
	nc          *natsgo.Conn
	rdb         redis.UniversalClient
	redisWrites chan *presenceEntry // bounded async write queue

	// Stats (atomic)
	totalUpdates atomic.Int64
	onlineCount  atomic.Int64
}

type presenceShard struct {
	mu      sync.RWMutex
	entries map[string]*presenceEntry
}

// presenceEntry is the internal per-user presence record.
// It doubles as the NATS gossip payload (JSON-encoded).
type presenceEntry struct {
	UserID      string `json:"user_id"`
	DeviceID    string `json:"device_id"`
	Status      string `json:"status"` // online, away, dnd, typing, offline
	TimestampMs int64  `json:"timestamp_ms"`
	ServerID    string `json:"server_id"` // originating pod — used to break LWW loops
}

// ── Constructor & options ─────────────────────────────────────────────────────

// Option configures optional integrations on PresenceService.
type Option func(*PresenceService)

// WithNATS enables cross-pod presence gossip over NATS core pub/sub.
func WithNATS(nc *natsgo.Conn, serverID string) Option {
	return func(ps *PresenceService) {
		ps.nc = nc
		ps.serverID = serverID
	}
}

// WithRedis enables TTL-based persistence and startup state restore.
// Writes are queued and flushed asynchronously; the queue is bounded at
// 4096 entries — drops are acceptable since the next heartbeat will re-sync.
func WithRedis(rdb redis.UniversalClient) Option {
	return func(ps *PresenceService) {
		ps.rdb = rdb
		ps.redisWrites = make(chan *presenceEntry, 4096)
		go ps.redisWriteLoop()
	}
}

func NewPresenceService(log zerolog.Logger, heartbeatTimeout time.Duration, opts ...Option) *PresenceService {
	ps := &PresenceService{
		heartbeatTimeout: heartbeatTimeout,
		log:              log,
	}

	for i := range ps.shards {
		ps.shards[i] = &presenceShard{
			entries: make(map[string]*presenceEntry, 4096),
		}
	}

	for _, opt := range opts {
		opt(ps)
	}

	go ps.evictionLoop()
	return ps
}

// ── Public API ────────────────────────────────────────────────────────────────

// UpdatePresence applies a LWW update from a local source (HTTP handler or
// gateway heartbeat). Returns true if the update was accepted and applied.
func (ps *PresenceService) UpdatePresence(userID, deviceID, status string) bool {
	now := time.Now().UnixMilli()
	entry := &presenceEntry{
		UserID:      userID,
		DeviceID:    deviceID,
		Status:      status,
		TimestampMs: now,
		ServerID:    ps.serverID,
	}

	if !ps.applyEntry(entry) {
		return false
	}

	ps.totalUpdates.Add(1)
	metrics.PresenceUpdates.Inc()

	// Cross-pod gossip — best-effort, non-blocking.
	if ps.nc != nil {
		if data, err := json.Marshal(entry); err == nil {
			_ = ps.nc.Publish("presence.update."+userID, data)
		}
	}

	// Redis persistence — async, bounded queue.
	if ps.redisWrites != nil {
		select {
		case ps.redisWrites <- entry:
		default: // Drop if queue full; next heartbeat will re-sync.
		}
	}

	return true
}

// GetStatus returns the current effective presence for a user.
// Returns "offline" if the entry is stale or missing.
func (ps *PresenceService) GetStatus(userID string) string {
	s := ps.shardFor(userID)
	s.mu.RLock()
	entry, ok := s.entries[userID]
	s.mu.RUnlock()

	if !ok {
		return "offline"
	}

	if time.Now().UnixMilli()-entry.TimestampMs > ps.heartbeatTimeout.Milliseconds() {
		return "offline"
	}

	return entry.Status
}

// GetBulkStatus returns presence for multiple users in a single sweep.
// Optimised for room member lookups where all results are needed together.
func (ps *PresenceService) GetBulkStatus(userIDs []string) []map[string]string {
	results := make([]map[string]string, 0, len(userIDs))
	now := time.Now().UnixMilli()
	timeoutMs := ps.heartbeatTimeout.Milliseconds()

	for _, uid := range userIDs {
		s := ps.shardFor(uid)
		s.mu.RLock()
		entry, ok := s.entries[uid]
		s.mu.RUnlock()

		status := "offline"
		if ok && now-entry.TimestampMs <= timeoutMs {
			status = entry.Status
		}

		results = append(results, map[string]string{"user_id": uid, "status": status})
	}

	return results
}

// Stats returns a snapshot of service metrics for the /stats endpoint.
func (ps *PresenceService) Stats() map[string]any {
	totalTracked := 0
	for _, s := range ps.shards {
		s.mu.RLock()
		totalTracked += len(s.entries)
		s.mu.RUnlock()
	}

	return map[string]any{
		"total_tracked":         totalTracked,
		"online_count":          ps.onlineCount.Load(),
		"total_updates":         ps.totalUpdates.Load(),
		"shard_count":           256,
		"heartbeat_timeout_sec": ps.heartbeatTimeout.Seconds(),
		"server_id":             ps.serverID,
	}
}

// StartNATSSubscription subscribes to "presence.update.>" and merges incoming
// updates from other pods using LWW semantics. Returns the subscription for
// graceful unsubscribe on shutdown. No-op if NATS is not configured.
func (ps *PresenceService) StartNATSSubscription() (*natsgo.Subscription, error) {
	if ps.nc == nil {
		return nil, nil
	}

	return ps.nc.Subscribe("presence.update.>", func(msg *natsgo.Msg) {
		var entry presenceEntry
		if err := json.Unmarshal(msg.Data, &entry); err != nil {
			ps.log.Error().Err(err).Msg("invalid presence gossip payload")
			return
		}

		ps.mergeRemote(&entry)
	})
}

// LoadFromRedis restores in-memory presence state from Redis on startup.
// Should be called once before serving traffic. No-op if Redis is not configured.
func (ps *PresenceService) LoadFromRedis(ctx context.Context) error {
	if ps.rdb == nil {
		return nil
	}
	ps.log.Info().Msg("restoring presence state from redis")

	var (
		cursor   uint64
		restored int
	)
	for {
		keys, next, err := ps.rdb.Scan(ctx, cursor, "presence:user:*", 200).Result()
		if err != nil {
			return err
		}

		for _, key := range keys {
			data, err := ps.rdb.Get(ctx, key).Bytes()
			if err != nil {
				continue
			}

			var entry presenceEntry
			if json.Unmarshal(data, &entry) != nil {
				continue
			}
			// Apply directly (bypassing publish) using the same LWW logic.
			if ps.applyEntry(&entry) {
				restored++
			}
		}

		cursor = next
		if cursor == 0 {
			break
		}
	}

	ps.log.Info().Int("restored", restored).Msg("presence state restored")
	return nil
}

// ── Internal helpers ──────────────────────────────────────────────────────────

// applyEntry atomically applies a presence entry to the shard using LWW semantics.
// Returns true if the entry was accepted (newer than what's stored).
func (ps *PresenceService) applyEntry(entry *presenceEntry) bool {
	s := ps.shardFor(entry.UserID)
	s.mu.Lock()
	existing, ok := s.entries[entry.UserID]
	if ok && existing.TimestampMs >= entry.TimestampMs {
		s.mu.Unlock()
		return false // Stale — discard.
	}
	wasOnline := ok && existing.Status != "offline"
	isOnline := entry.Status != "offline"
	s.entries[entry.UserID] = entry
	s.mu.Unlock()

	if !wasOnline && isOnline {
		ps.onlineCount.Add(1)
		metrics.OnlineUsers.Set(float64(ps.onlineCount.Load()))
	} else if wasOnline && !isOnline {
		ps.onlineCount.Add(-1)
		metrics.OnlineUsers.Set(float64(ps.onlineCount.Load()))
	}

	return true
}

// mergeRemote applies an update received from another pod via NATS.
// Identical to applyEntry but skips updates that originated from this server
// to prevent echo loops.
func (ps *PresenceService) mergeRemote(entry *presenceEntry) {
	if entry.ServerID == ps.serverID && ps.serverID != "" {
		return // Echo from ourselves — ignore.
	}

	ps.applyEntry(entry)
}

func (ps *PresenceService) shardFor(userID string) *presenceShard {
	h := uint32(2166136261)
	for i := range len(userID) {
		h ^= uint32(userID[i])
		h *= 16777619
	}

	return ps.shards[h&255]
}

// redisWriteLoop drains the write queue and writes each entry to Redis with a
// TTL matching the heartbeat timeout. One goroutine per service instance.
func (ps *PresenceService) redisWriteLoop() {
	for entry := range ps.redisWrites {
		data, err := json.Marshal(entry)
		if err != nil {
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		start := time.Now()
		ps.rdb.Set(ctx, "presence:user:"+entry.UserID, data, ps.heartbeatTimeout)
		metrics.RedisLatency.WithLabelValues("set").Observe(time.Since(start).Seconds())
		cancel()
	}
}

// evictionLoop removes stale entries every 30 seconds and updates metrics.
func (ps *PresenceService) evictionLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		evicted := 0
		now := time.Now().UnixMilli()
		timeoutMs := ps.heartbeatTimeout.Milliseconds()

		for _, s := range ps.shards {
			s.mu.Lock()
			for uid, entry := range s.entries {
				if now-entry.TimestampMs > timeoutMs {
					if entry.Status != "offline" {
						ps.onlineCount.Add(-1)
					}
					delete(s.entries, uid)
					evicted++
				}
			}

			s.mu.Unlock()
		}

		if evicted > 0 {
			ps.log.Info().Int("evicted", evicted).Msg("evicted stale presence entries")
		}

		metrics.OnlineUsers.Set(float64(ps.onlineCount.Load()))
	}
}
