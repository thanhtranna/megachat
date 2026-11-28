package backpressure

import (
	"context"
	"math/rand"
	"testing"
	"time"
)

func TestGateBoundsAndRecovery(t *testing.T) {
	g := New(3, 10)
	held := []func(){}
	for i := 0; i < 10000; i++ {
		if len(held) > 0 && rand.Intn(2) == 0 {
			held[0]()
			held[0]()
			held = held[1:]
		} else {
			release, err := g.Admit()
			if len(held) == 3 {
				if err == nil {
					t.Fatal("capacity exceeded")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, release)
			}
		}
	}
	for _, release := range held {
		release()
	}
	for _, tc := range []struct {
		lag     uint64
		healthy bool
	}{{10, true}, {0, false}} {
		g.Sample(tc.lag, tc.healthy)
		if release, err := g.Admit(); err == nil {
			release()
			t.Fatal("unhealthy admission")
		}
	}
	g.Sample(0, true)
	g.sampled = time.Now().Add(-6 * time.Second)
	if _, err := g.Admit(); err == nil {
		t.Fatal("stale sample admitted")
	}
	g.Sample(0, true)
	release, err := g.Admit()
	if err != nil {
		t.Fatal(err)
	}
	release()
}
func TestMonitorCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	New(1, 1).Monitor(ctx, nil)
}
