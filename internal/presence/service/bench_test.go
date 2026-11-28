package service

import (
	"fmt"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func newTestPresenceService() *PresenceService {
	return NewPresenceService(zerolog.Nop(), 90*time.Second)
}

// BenchmarkUpdatePresence_SameUser measures the stale-rejection fast path.
// In production, rapid heartbeats from the same device hit this path when
// they arrive within the same millisecond.
func BenchmarkUpdatePresence_SameUser(b *testing.B) {
	ps := newTestPresenceService()
	for b.Loop() {
		ps.UpdatePresence("user-1", "device-1", "online")
	}
}

// BenchmarkUpdatePresence_UniqueUsers measures the actual write path:
// new entry creation and online-count increment.
func BenchmarkUpdatePresence_UniqueUsers(b *testing.B) {
	ps := newTestPresenceService()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		ps.UpdatePresence(fmt.Sprintf("user-%d", i), "device-1", "online")
		i++
	}
}

func BenchmarkUpdatePresence_Parallel(b *testing.B) {
	ps := newTestPresenceService()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ps.UpdatePresence(fmt.Sprintf("user-%d", i%10_000), "device-1", "online")
			i++
		}
	})
}

func BenchmarkGetStatus(b *testing.B) {
	ps := newTestPresenceService()
	ps.UpdatePresence("user-1", "device-1", "online")
	for b.Loop() {
		ps.GetStatus("user-1")
	}
}

func BenchmarkGetStatus_Missing(b *testing.B) {
	ps := newTestPresenceService()
	for b.Loop() {
		ps.GetStatus("user-unknown")
	}
}

func BenchmarkGetStatus_Parallel(b *testing.B) {
	ps := newTestPresenceService()
	for i := range 10_000 {
		ps.UpdatePresence(fmt.Sprintf("user-%d", i), "device-1", "online")
	}
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ps.GetStatus(fmt.Sprintf("user-%d", i%10_000))
			i++
		}
	})
}

func benchmarkGetBulkStatus(b *testing.B, count int) {
	b.Helper()
	ps := newTestPresenceService()
	userIDs := make([]string, count)
	for i := range count {
		uid := fmt.Sprintf("user-%d", i)
		userIDs[i] = uid
		ps.UpdatePresence(uid, "device-1", "online")
	}
	b.ReportAllocs()
	for b.Loop() {
		ps.GetBulkStatus(userIDs)
	}
}

func BenchmarkGetBulkStatus_10(b *testing.B)   { benchmarkGetBulkStatus(b, 10) }
func BenchmarkGetBulkStatus_100(b *testing.B)  { benchmarkGetBulkStatus(b, 100) }
func BenchmarkGetBulkStatus_1000(b *testing.B) { benchmarkGetBulkStatus(b, 1000) }

func BenchmarkPresenceStats(b *testing.B) {
	ps := newTestPresenceService()
	for i := range 10_000 {
		ps.UpdatePresence(fmt.Sprintf("user-%d", i), "device-1", "online")
	}
	for b.Loop() {
		ps.Stats()
	}
}
