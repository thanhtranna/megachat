package service

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/rs/zerolog"
)

func makeRecipients(n int) []string {
	ids := make([]string, n)
	for i := range n {
		ids[i] = fmt.Sprintf("user-%d", i)
	}
	return ids
}

func newTestPushService() *PushService {
	ps := NewPushService(64, zerolog.Nop())
	// Drain the task channel so queue never fills during benchmarks
	go func() {
		for range ps.taskCh {
		}
	}()
	return ps
}

func newEnvelope(recipients int) *PushEnvelope {
	content, _ := json.Marshal(map[string]string{"text": "hello world"})
	return &PushEnvelope{
		MessageID:    "msg-bench-1",
		RoomID:       "room-1",
		SenderID:     "user-sender",
		RecipientIDs: makeRecipients(recipients),
		Content:      content,
		Priority:     "normal",
	}
}

func BenchmarkSelectStrategy(b *testing.B) {
	cases := []int{1, 10, 50, 51, 5000, 10001}
	for b.Loop() {
		for _, n := range cases {
			selectStrategy(n)
		}
	}
}

// BenchmarkDeliver_Direct benchmarks fan-out to ≤50 recipients (direct strategy).
func BenchmarkDeliver_Direct(b *testing.B) {
	ps := newTestPushService()
	env := newEnvelope(10)
	for b.Loop() {
		_ = ps.Deliver(env)
	}
}

// BenchmarkDeliver_Batched benchmarks fan-out to 50–10K recipients (batched strategy).
func BenchmarkDeliver_Batched_200(b *testing.B) {
	ps := newTestPushService()
	env := newEnvelope(200)
	b.ReportAllocs()
	for b.Loop() {
		_ = ps.Deliver(env)
	}
}

func BenchmarkDeliver_Batched_5000(b *testing.B) {
	ps := newTestPushService()
	env := newEnvelope(5000)
	b.ReportAllocs()
	for b.Loop() {
		_ = ps.Deliver(env)
	}
}

// BenchmarkDeliver_Tiered benchmarks fan-out to >10K recipients (tiered falls back to batched).
func BenchmarkDeliver_Tiered_50000(b *testing.B) {
	ps := newTestPushService()
	env := newEnvelope(50_000)
	b.ReportAllocs()
	for b.Loop() {
		_ = ps.Deliver(env)
	}
}

func BenchmarkDeliver_Direct_Parallel(b *testing.B) {
	ps := newTestPushService()
	env := newEnvelope(10)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = ps.Deliver(env)
		}
	})
}

func BenchmarkDeliver_Batched_Parallel(b *testing.B) {
	ps := newTestPushService()
	env := newEnvelope(500)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = ps.Deliver(env)
		}
	})
}

func BenchmarkPushStats(b *testing.B) {
	ps := newTestPushService()
	for b.Loop() {
		ps.Stats()
	}
}
