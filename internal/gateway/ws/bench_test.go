package ws

import (
	"fmt"
	"testing"

	"github.com/rs/zerolog"
)

func newTestConn(id, userID string) *Connection {
	c := NewConnection(id, userID, "", "")
	c.Rooms = make(map[string]bool)
	return c
}

func BenchmarkShardFor(b *testing.B) {
	for b.Loop() {
		shardFor("user-1234567890abcdef")
	}
}

func BenchmarkHubRegister(b *testing.B) {
	hub := NewHub(zerolog.Nop())
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		c := newTestConn(fmt.Sprintf("conn-%d", i), fmt.Sprintf("user-%d", i))
		hub.Register(c)
		i++
	}
}

func BenchmarkHubRegisterUnregister(b *testing.B) {
	hub := NewHub(zerolog.Nop())
	b.ReportAllocs()
	for b.Loop() {
		c := newTestConn("conn-bench", "user-bench")
		hub.Register(c)
		hub.Unregister(c)
	}
}

func BenchmarkHubJoinLeaveRoom(b *testing.B) {
	hub := NewHub(zerolog.Nop())
	c := newTestConn("conn-1", "user-1")
	hub.Register(c)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		roomID := fmt.Sprintf("room-%d", i%1000)
		hub.JoinRoom(c.ID, roomID)
		hub.LeaveRoom(c.ID, roomID)
		i++
	}
}

func BenchmarkHubRoomMemberCount(b *testing.B) {
	hub := NewHub(zerolog.Nop())
	roomID := "room-bench"
	for i := range 1000 {
		c := newTestConn(fmt.Sprintf("conn-%d", i), fmt.Sprintf("user-%d", i))
		hub.Register(c)
		hub.JoinRoom(c.ID, roomID)
	}
	for b.Loop() {
		hub.RoomMemberCount(roomID)
	}
}

// benchmarkBroadcast sets up a room with N members and benchmarks BroadcastToRoom.
// Each connection has a drain goroutine to prevent backpressure from channel fills.
func benchmarkBroadcast(b *testing.B, members int) {
	b.Helper()
	hub := NewHub(zerolog.Nop())
	roomID := "room-bench"

	conns := make([]*Connection, members)
	for i := range members {
		c := newTestConn(fmt.Sprintf("conn-%d", i), fmt.Sprintf("user-%d", i))
		conns[i] = c
		hub.Register(c)
		hub.JoinRoom(c.ID, roomID)
		go func(ch chan []byte, done chan struct{}) {
			for {
				select {
				case <-ch:
				case <-done:
					return
				}
			}
		}(c.Send, c.done)
	}

	data := []byte(`{"type":"message","content":"hello world from benchmarkBroadcast"}`)
	b.ReportAllocs()
	for b.Loop() {
		hub.BroadcastToRoom(roomID, data, "")
	}

	for _, c := range conns {
		hub.Unregister(c) // closes c.done, stops drain goroutine
	}
}

func BenchmarkHubBroadcastToRoom_10(b *testing.B)   { benchmarkBroadcast(b, 10) }
func BenchmarkHubBroadcastToRoom_100(b *testing.B)  { benchmarkBroadcast(b, 100) }
func BenchmarkHubBroadcastToRoom_1000(b *testing.B) { benchmarkBroadcast(b, 1000) }

func BenchmarkHubSendToUser_3Devices(b *testing.B) {
	hub := NewHub(zerolog.Nop())
	userID := "user-multidevice"
	for i := range 3 {
		c := newTestConn(fmt.Sprintf("conn-dev-%d", i), userID)
		hub.Register(c)
		go func(ch chan []byte) {
			for range ch {
			}
		}(c.Send)
	}
	data := []byte(`{"type":"message","content":"hello"}`)
	for b.Loop() {
		hub.SendToUser(userID, data)
	}
}

func BenchmarkHubBroadcast_Parallel(b *testing.B) {
	hub := NewHub(zerolog.Nop())
	roomID := "room-parallel"
	for i := range 100 {
		c := newTestConn(fmt.Sprintf("conn-%d", i), fmt.Sprintf("user-%d", i))
		hub.Register(c)
		hub.JoinRoom(c.ID, roomID)
		go func(ch chan []byte, done chan struct{}) {
			for {
				select {
				case <-ch:
				case <-done:
					return
				}
			}
		}(c.Send, c.done)
	}
	data := []byte(`{"type":"message","content":"parallel bench"}`)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			hub.BroadcastToRoom(roomID, data, "")
		}
	})
}

func BenchmarkHubRegister_Parallel(b *testing.B) {
	hub := NewHub(zerolog.Nop())
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c := newTestConn(fmt.Sprintf("conn-p-%d", i), fmt.Sprintf("user-p-%d", i))
			hub.Register(c)
			i++
		}
	})
}
