package service

import (
	"fmt"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestSelectStrategy(t *testing.T) {
	cases := []struct {
		n    int
		want FanoutStrategy
	}{
		{1, StrategyDirect},
		{batchSize, StrategyDirect},
		{batchSize + 1, StrategyBatched},
		{10_000, StrategyBatched},
		{10_001, StrategyTiered},
	}
	for _, tc := range cases {
		if got := selectStrategy(tc.n); got != tc.want {
			t.Errorf("selectStrategy(%d) = %s, want %s", tc.n, got, tc.want)
		}
	}
}

func TestDeliver_RejectsEmptyRecipients(t *testing.T) {
	svc := NewPushService(1, zerolog.Nop())
	if err := svc.Deliver(&PushEnvelope{RoomID: "r", RecipientIDs: nil}); err == nil {
		t.Fatal("expected error for zero recipients")
	}
}

func TestDeliver_DirectEnqueuesOneTask(t *testing.T) {
	// 0 workers → nothing drains the channel, so we can inspect queue_len.
	svc := NewPushService(0, zerolog.Nop())
	if err := svc.Deliver(&PushEnvelope{RoomID: "r", RecipientIDs: []string{"u1", "u2", "u3"}}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := len(svc.taskCh); got != 1 {
		t.Fatalf("direct strategy should enqueue exactly 1 task, got %d", got)
	}
}

func TestDeliver_BatchedEnqueuesCeilNOverBatchSize(t *testing.T) {
	svc := NewPushService(0, zerolog.Nop())
	recips := make([]string, 120) // ceil(120/50) = 3 batches
	for i := range recips {
		recips[i] = fmt.Sprintf("u%d", i)
	}
	if err := svc.Deliver(&PushEnvelope{RoomID: "r", RecipientIDs: recips}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if got := len(svc.taskCh); got != 3 {
		t.Fatalf("batched: want 3 tasks, got %d", got)
	}
}

func TestDeliver_WorkersDrainAndIncrementDelivered(t *testing.T) {
	svc := NewPushService(4, zerolog.Nop())
	// nc == nil → processTask skips the NATS publish and just counts delivered.
	err := svc.Deliver(&PushEnvelope{RoomID: "r", RecipientIDs: []string{"u1", "u2", "u3"}})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for svc.delivered.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := svc.delivered.Load(); got != 3 {
		t.Fatalf("delivered: want 3, got %d", got)
	}
}

func TestEnqueue_ReturnsErrorWhenQueueFull(t *testing.T) {
	svc := NewPushService(0, zerolog.Nop())
	// Fill the channel.
	for i := 0; i < cap(svc.taskCh); i++ {
		svc.taskCh <- &deliveryTask{envelope: &PushEnvelope{}, targetIDs: []string{"u"}}
	}
	if err := svc.enqueue(&deliveryTask{envelope: &PushEnvelope{}, targetIDs: []string{"u"}}); err == nil {
		t.Fatal("expected error when queue full")
	}
	if got := svc.failed.Load(); got == 0 {
		t.Fatal("failed counter should increment on queue overflow")
	}
}

func TestStats_HasExpectedFields(t *testing.T) {
	svc := NewPushService(2, zerolog.Nop())
	s := svc.Stats()
	for _, k := range []string{"workers", "delivered", "failed", "in_flight", "queue_len", "queue_cap", "nats_ok"} {
		if _, ok := s[k]; !ok {
			t.Errorf("Stats missing key %q", k)
		}
	}
	if s["workers"] != 2 {
		t.Fatalf("workers: want 2, got %v", s["workers"])
	}
}
