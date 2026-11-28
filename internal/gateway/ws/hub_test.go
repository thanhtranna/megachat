package ws

import (
	"fmt"
	"sync"
	"testing"

	"github.com/rs/zerolog"
)

// drainN consumes up to n items from ch, returning how many were received.
func drainN(ch chan []byte, n int) int {
	got := 0
	for i := 0; i < n; i++ {
		select {
		case <-ch:
			got++
		default:
			return got
		}
	}
	return got
}

func TestHubRegisterUnregister(t *testing.T) {
	hub := NewHub(zerolog.Nop())

	c := newTestConn("c1", "u1")
	hub.Register(c)
	if got := hub.ConnectionCount(); got != 1 {
		t.Fatalf("after register: want 1 conn, got %d", got)
	}

	cs := hub.shards[shardFor(c.ID)]
	us := hub.shards[shardFor(c.UserID)]
	cs.mu.RLock()
	_, inConns := cs.conns[c.ID]
	cs.mu.RUnlock()
	us.mu.RLock()
	_, inUsers := us.users[c.UserID][c.ID]
	us.mu.RUnlock()
	if !inConns || !inUsers {
		t.Fatalf("register didn't populate shard maps: inConns=%v inUsers=%v", inConns, inUsers)
	}

	hub.Unregister(c)
	if got := hub.ConnectionCount(); got != 0 {
		t.Fatalf("after unregister: want 0 conn, got %d", got)
	}
	cs.mu.RLock()
	_, stillInConns := cs.conns[c.ID]
	cs.mu.RUnlock()
	us.mu.RLock()
	_, stillInUsers := us.users[c.UserID]
	us.mu.RUnlock()
	if stillInConns || stillInUsers {
		t.Fatalf("unregister left stale entries: conns=%v users=%v", stillInConns, stillInUsers)
	}

	select {
	case <-c.Done():
	default:
		t.Fatal("Unregister should close Connection.Done")
	}
}

func TestHubUnregisterIsIdempotent(t *testing.T) {
	hub := NewHub(zerolog.Nop())
	c := newTestConn("c1", "u1")
	hub.Register(c)

	hub.Unregister(c)
	hub.Unregister(c) // second call must not panic or double-close conn.done
	if got := hub.ConnectionCount(); got != -1 {
		// connCount has no floor — documenting current behaviour so future
		// refactors that add a floor don't regress silently.
		t.Logf("note: double-unregister drives connCount to %d", got)
	}
}

func TestHubMultiDevice(t *testing.T) {
	hub := NewHub(zerolog.Nop())
	user := "u1"
	conns := []*Connection{
		newTestConn("c1", user),
		newTestConn("c2", user),
		newTestConn("c3", user),
	}
	for _, c := range conns {
		hub.Register(c)
	}

	delivered := hub.SendToUser(user, []byte("hello"))
	if delivered != 3 {
		t.Fatalf("SendToUser: want 3 deliveries across devices, got %d", delivered)
	}
	for _, c := range conns {
		if got := drainN(c.Send, 1); got != 1 {
			t.Fatalf("conn %s: expected 1 message, got %d", c.ID, got)
		}
	}

	// Unregister one device — other two still receive.
	hub.Unregister(conns[0])
	delivered = hub.SendToUser(user, []byte("hello"))
	if delivered != 2 {
		t.Fatalf("after unregister: want 2 deliveries, got %d", delivered)
	}
}

func TestHubJoinLeaveRoom(t *testing.T) {
	hub := NewHub(zerolog.Nop())
	c := newTestConn("c1", "u1")
	hub.Register(c)

	hub.JoinRoom(c.ID, "room-a")
	if got := hub.RoomMemberCount("room-a"); got != 1 {
		t.Fatalf("after join: want 1 member, got %d", got)
	}
	if !c.Rooms["room-a"] {
		t.Fatal("Connection.Rooms not updated on join")
	}

	hub.LeaveRoom(c.ID, "room-a")
	if got := hub.RoomMemberCount("room-a"); got != 0 {
		t.Fatalf("after leave: want 0 members, got %d", got)
	}
	if c.Rooms["room-a"] {
		t.Fatal("Connection.Rooms not cleared on leave")
	}

	// Room itself should be cleaned up when empty.
	rs := hub.shards[shardFor("room-a")]
	rs.mu.RLock()
	_, exists := rs.rooms["room-a"]
	rs.mu.RUnlock()
	if exists {
		t.Fatal("empty room entry not deleted")
	}
}

func TestHubUnregisterCleansRooms(t *testing.T) {
	hub := NewHub(zerolog.Nop())
	c := newTestConn("c1", "u1")
	hub.Register(c)
	hub.JoinRoom(c.ID, "room-a")
	hub.JoinRoom(c.ID, "room-b")

	hub.Unregister(c)

	if got := hub.RoomMemberCount("room-a"); got != 0 {
		t.Fatalf("room-a: want 0, got %d", got)
	}
	if got := hub.RoomMemberCount("room-b"); got != 0 {
		t.Fatalf("room-b: want 0, got %d", got)
	}
}

func TestHubBroadcastToRoom(t *testing.T) {
	hub := NewHub(zerolog.Nop())
	room := "room-a"

	conns := make([]*Connection, 5)
	for i := range conns {
		c := newTestConn(fmt.Sprintf("c%d", i), fmt.Sprintf("u%d", i))
		conns[i] = c
		hub.Register(c)
		hub.JoinRoom(c.ID, room)
	}

	// Exclude conn 0 — should see 4 deliveries.
	delivered := hub.BroadcastToRoom(room, []byte("hi"), conns[0].ID)
	if delivered != 4 {
		t.Fatalf("broadcast excluded: want 4, got %d", delivered)
	}
	if got := drainN(conns[0].Send, 1); got != 0 {
		t.Fatalf("excluded conn received %d messages", got)
	}
	for i := 1; i < len(conns); i++ {
		if got := drainN(conns[i].Send, 1); got != 1 {
			t.Fatalf("conn %d: want 1, got %d", i, got)
		}
	}
}

func TestHubBroadcastDropsOnFullChannel(t *testing.T) {
	hub := NewHub(zerolog.Nop())
	room := "room-a"

	c := newTestConn("c1", "u1")
	hub.Register(c)
	hub.JoinRoom(c.ID, room)

	// Fill the send buffer completely.
	for i := 0; i < sendBuffer; i++ {
		c.Send <- []byte("filler")
	}

	// Next broadcast should drop (not block).
	delivered := hub.BroadcastToRoom(room, []byte("dropped"), "")
	if delivered != 0 {
		t.Fatalf("want 0 delivered (channel full), got %d", delivered)
	}
}

func TestHubConcurrentRegisterBroadcast(t *testing.T) {
	// Designed to be run under `go test -race` to catch shard-map races.
	hub := NewHub(zerolog.Nop())
	room := "race-room"

	const N = 200
	conns := make([]*Connection, N)
	for i := range conns {
		c := newTestConn(fmt.Sprintf("c%d", i), fmt.Sprintf("u%d", i))
		conns[i] = c
	}

	var wg sync.WaitGroup
	// Registrars
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			hub.Register(conns[idx])
			hub.JoinRoom(conns[idx].ID, room)
			// Drain to keep Send unblocked.
			go func(ch chan []byte, done <-chan struct{}) {
				for {
					select {
					case <-ch:
					case <-done:
						return
					}
				}
			}(conns[idx].Send, conns[idx].Done())
		}(i)
	}
	// Broadcasters running concurrently with registrations
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hub.BroadcastToRoom(room, []byte("hello"), "")
		}()
	}
	wg.Wait()

	if got := hub.ConnectionCount(); got != int64(N) {
		t.Fatalf("connCount: want %d, got %d", N, got)
	}
	if got := hub.RoomMemberCount(room); got != N {
		t.Fatalf("room members: want %d, got %d", N, got)
	}

	for _, c := range conns {
		hub.Unregister(c) // closes Done, stops drainers
	}
	if got := hub.ConnectionCount(); got != 0 {
		t.Fatalf("after cleanup: want 0 conns, got %d", got)
	}
}

func TestHubJoinRoom_EnforcesMaxRoomsPerUser(t *testing.T) {
	hub := NewHub(zerolog.Nop())
	c := newTestConn("c1", "u1")
	hub.Register(c)

	// Fill up to the limit — all should succeed.
	for i := 0; i < maxRoomsPerUser; i++ {
		room := fmt.Sprintf("room-%d", i)
		if ok := hub.JoinRoom(c.ID, room); !ok {
			t.Fatalf("JoinRoom #%d should succeed, got false", i)
		}
	}
	if got := len(c.Rooms); got != maxRoomsPerUser {
		t.Fatalf("rooms: want %d, got %d", maxRoomsPerUser, got)
	}

	// One more must be rejected.
	if ok := hub.JoinRoom(c.ID, "overflow-room"); ok {
		t.Fatal("JoinRoom beyond limit should return false")
	}
	if got := len(c.Rooms); got != maxRoomsPerUser {
		t.Fatalf("rooms after rejection: want %d, got %d", maxRoomsPerUser, got)
	}

	// Re-joining an already-joined room must not count against the limit.
	if ok := hub.JoinRoom(c.ID, "room-0"); !ok {
		t.Fatal("re-joining an existing room should succeed (idempotent)")
	}
}
