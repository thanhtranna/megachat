// Package backpressure bounds gateway work and sheds load before acceptance.
package backpressure

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/megachat/megachat/internal/common/metrics"
)

var ErrOverloaded = errors.New("overloaded; retry with the same message ID")

type Gate struct {
	slots     chan struct{}
	mu        sync.RWMutex
	monitored bool
	healthy   bool
	lag       uint64
	maxLag    uint64
	sampled   time.Time
}

func New(inflight int, maxLag uint64) *Gate {
	if inflight < 1 {
		inflight = 256
	}
	if maxLag < 1 {
		maxLag = 10000
	}
	return &Gate{slots: make(chan struct{}, inflight), maxLag: maxLag}
}
func (g *Gate) Sample(lag uint64, healthy bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.monitored = true
	g.lag = lag
	g.healthy = healthy
	g.sampled = time.Now()
}
func (g *Gate) Admit() (func(), error) {
	g.mu.RLock()
	reason := ""
	if g.monitored {
		if !g.healthy || time.Since(g.sampled) > 5*time.Second {
			reason = "dependency"
		} else if g.lag >= g.maxLag {
			reason = "backlog"
		}
	}
	g.mu.RUnlock()
	if reason != "" {
		metrics.AdmissionRejected.WithLabelValues(reason).Inc()
		return nil, ErrOverloaded
	}
	select {
	case g.slots <- struct{}{}:
		metrics.InflightSends.Inc()
		var once sync.Once
		return func() { once.Do(func() { <-g.slots; metrics.InflightSends.Dec() }) }, nil
	default:
		metrics.AdmissionRejected.WithLabelValues("inflight").Inc()
		return nil, ErrOverloaded
	}
}

// Monitor samples both durable consumers. Missing/stale information fails closed.
func (g *Gate) Monitor(ctx context.Context, js jetstream.JetStream) {
	g.Sample(0, false)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		var total uint64
		healthy := js != nil
		if js != nil {
			for _, dep := range []struct{ stream, name string }{{"CHAT", "chat-service"}, {"PUSH", "push-service"}} {
				sampleCtx, cancel := context.WithTimeout(ctx, time.Second)
				consumer, err := js.Consumer(sampleCtx, dep.stream, dep.name)
				if err == nil {
					var info *jetstream.ConsumerInfo
					info, err = consumer.Info(sampleCtx)
					if err == nil {
						lag := info.NumPending + uint64(info.NumAckPending)
						total += lag
						metrics.ConsumerLag.WithLabelValues(dep.name).Set(float64(lag))
					}
				}
				cancel()
				if err != nil {
					healthy = false
				}
			}
		}
		g.Sample(total, healthy)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
