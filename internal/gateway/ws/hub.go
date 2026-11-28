package ws

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel/trace"

	"github.com/megachat/megachat/internal/common/metrics"
)

const (
	numShards       = 256 // Power of 2 for fast modulo via bitmask
	shardMask       = numShards - 1
	sendBuffer      = 256
	maxRoomsPerUser = 500
)

// Hub manages all WebSocket connections with sharded locking for 100K+ concurrent connections.
// Sharding eliminates lock contention that would otherwise kill throughput at scale.
type Hub struct {
	shards    [numShards]*shard
	connCount atomic.Int64
	log       zerolog.Logger
}

type shard struct {
	mu    sync.RWMutex
	conns map[string]*Connection     // connID -> Connection
	rooms map[string]map[string]bool // roomID -> set of connIDs
	users map[string]map[string]bool // userID -> set of connIDs (multi-device)
}

// Connection represents a single WebSocket connection.
//
// Concurrency model: the Send channel is owned by the connection; only the
// connection's writePump consumes from it. To avoid sending on a closed channel
// (panic) and to never leak buffered messages, producers must use TrySend,
// which serializes against close via mu.
type Connection struct {
	TraceParent trace.SpanContext
	ID          string
	UserID      string
	Username    string
	AccessToken string // immutable after registration; revalidated during websocket lifetime
	DeviceID    string
	Rooms       map[string]bool
	Send        chan []byte
	done        chan struct{}
	closeOnce   sync.Once
	mu          sync.RWMutex // guards closed flag + Send close
	closed      bool
	createdAt   time.Time
}

// TrySend non-blockingly enqueues data for the writePump.
// Returns false if the connection is closed or the buffer is full (slow consumer).
// Safe for concurrent use across many goroutines.
func (c *Connection) TrySend(data []byte) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return false
	}
	select {
	case c.Send <- data:
		return true
	default:
		return false
	}
}

// close marks the connection closed and closes its Send channel.
// Subsequent TrySend calls return false without panicking. Idempotent.
func (c *Connection) close() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		close(c.Send)
		c.mu.Unlock()
		close(c.done)
	})
}

// NewConnection creates a Connection with all channels initialized.
func NewConnection(id, userID, username, deviceID string) *Connection {
	return &Connection{
		ID:        id,
		UserID:    userID,
		Username:  username,
		DeviceID:  deviceID,
		Rooms:     make(map[string]bool, 32),
		Send:      make(chan []byte, sendBuffer),
		done:      make(chan struct{}),
		createdAt: time.Now(),
	}
}

// Done returns a channel that is closed when the connection has been unregistered,
// letting external goroutines (e.g. presence heartbeat) tear down cleanly.
func (c *Connection) Done() <-chan struct{} { return c.done }

func NewHub(log zerolog.Logger) *Hub {
	h := &Hub{log: log}
	for i := range h.shards {
		h.shards[i] = &shard{
			conns: make(map[string]*Connection, 1024),
			rooms: make(map[string]map[string]bool, 4096),
			users: make(map[string]map[string]bool, 1024),
		}
	}

	return h
}

// shardFor returns the shard index for a given key using FNV-1a hash.
func shardFor(key string) int {
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}

	return int(h & shardMask)
}

// Register adds a connection to the hub. The conn map is sharded by connID,
// the user map is sharded by userID — letting SendToUser hit a single shard.
func (h *Hub) Register(conn *Connection) {
	cs := h.shards[shardFor(conn.ID)]
	cs.mu.Lock()
	cs.conns[conn.ID] = conn
	cs.mu.Unlock()

	us := h.shards[shardFor(conn.UserID)]
	us.mu.Lock()
	if us.users[conn.UserID] == nil {
		us.users[conn.UserID] = make(map[string]bool, 4)
	}
	us.users[conn.UserID][conn.ID] = true
	us.mu.Unlock()

	count := h.connCount.Add(1)
	metrics.ActiveConnections.Set(float64(count))
	metrics.ConnectionsTotal.WithLabelValues("accepted").Inc()
}

// Unregister removes a connection, cleans up room memberships, and closes the
// connection's Send channel exactly once. Idempotent.
func (h *Hub) Unregister(conn *Connection) {
	conn.close()

	for roomID := range conn.Rooms {
		rs := h.shards[shardFor(roomID)]
		rs.mu.Lock()
		if members, ok := rs.rooms[roomID]; ok {
			delete(members, conn.ID)
			if len(members) == 0 {
				delete(rs.rooms, roomID)
			}
		}

		rs.mu.Unlock()
	}

	cs := h.shards[shardFor(conn.ID)]
	cs.mu.Lock()
	delete(cs.conns, conn.ID)
	cs.mu.Unlock()

	us := h.shards[shardFor(conn.UserID)]
	us.mu.Lock()
	if userConns, ok := us.users[conn.UserID]; ok {
		delete(userConns, conn.ID)
		if len(userConns) == 0 {
			delete(us.users, conn.UserID)
		}
	}
	us.mu.Unlock()

	count := h.connCount.Add(-1)
	metrics.ActiveConnections.Set(float64(count))
	metrics.ConnectionsTotal.WithLabelValues("closed").Inc()
}

// JoinRoom adds a connection to a room. Returns false if the connection has
// already reached maxRoomsPerUser, leaving the room set unchanged.
func (h *Hub) JoinRoom(connID, roomID string) bool {
	cs := h.shards[shardFor(connID)]
	cs.mu.Lock()
	conn, ok := cs.conns[connID]
	if ok {
		if conn.Rooms == nil {
			conn.Rooms = make(map[string]bool, 32)
		}

		if !conn.Rooms[roomID] && len(conn.Rooms) >= maxRoomsPerUser {
			cs.mu.Unlock()
			return false
		}

		conn.Rooms[roomID] = true
	}
	cs.mu.Unlock()

	if !ok {
		return false
	}

	rs := h.shards[shardFor(roomID)]
	rs.mu.Lock()
	if rs.rooms[roomID] == nil {
		rs.rooms[roomID] = make(map[string]bool, 64)
	}
	rs.rooms[roomID][connID] = true
	rs.mu.Unlock()
	return true
}

// LeaveRoom removes a connection from a room.
func (h *Hub) LeaveRoom(connID, roomID string) {
	cs := h.shards[shardFor(connID)]
	cs.mu.Lock()
	if conn, ok := cs.conns[connID]; ok {
		delete(conn.Rooms, roomID)
	}
	cs.mu.Unlock()

	rs := h.shards[shardFor(roomID)]
	rs.mu.Lock()
	if members, ok := rs.rooms[roomID]; ok {
		delete(members, connID)
		if len(members) == 0 {
			delete(rs.rooms, roomID)
		}
	}

	rs.mu.Unlock()
}

// BroadcastToRoom sends a message to all connections in a room.
// Non-blocking: drops messages for slow connections rather than blocking the sender.
func (h *Hub) BroadcastToRoom(roomID string, data []byte, excludeConnID string) int {
	rs := h.shards[shardFor(roomID)]
	rs.mu.RLock()
	members := rs.rooms[roomID]
	connIDs := make([]string, 0, len(members))
	for cid := range members {
		if cid != excludeConnID {
			connIDs = append(connIDs, cid)
		}
	}

	rs.mu.RUnlock()

	delivered := 0
	for _, cid := range connIDs {
		cs := h.shards[shardFor(cid)]
		cs.mu.RLock()
		conn, ok := cs.conns[cid]
		cs.mu.RUnlock()

		if ok {
			if conn.TrySend(data) {
				delivered++
			} else {
				metrics.SlowConsumerDrops.WithLabelValues("broadcast").Inc()
				h.log.Warn().Str("conn_id", cid).Msg("dropping message for slow connection")
			}
		}
	}

	return delivered
}

// SendToUser sends a message to all devices of a user. O(1) shard lookup —
// user → shard is determined by userID hash (set in Register).
func (h *Hub) SendToUser(userID string, data []byte) int {
	us := h.shards[shardFor(userID)]
	us.mu.RLock()
	userConns := us.users[userID]
	cids := make([]string, 0, len(userConns))
	for cid := range userConns {
		cids = append(cids, cid)
	}
	us.mu.RUnlock()

	delivered := 0
	for _, cid := range cids {
		cs := h.shards[shardFor(cid)]
		cs.mu.RLock()
		conn, ok := cs.conns[cid]
		cs.mu.RUnlock()
		if !ok {
			continue
		}

		if conn.TrySend(data) {
			delivered++
		} else {
			metrics.SlowConsumerDrops.WithLabelValues("user").Inc()
		}
	}

	return delivered
}

// ConnectionCount returns current active connection count.
func (h *Hub) ConnectionCount() int64 {
	return h.connCount.Load()
}

// RoomMemberCount returns the number of connections in a room.
func (h *Hub) RoomMemberCount(roomID string) int {
	rs := h.shards[shardFor(roomID)]
	rs.mu.RLock()
	count := len(rs.rooms[roomID])
	rs.mu.RUnlock()
	return count
}
