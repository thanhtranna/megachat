// Package recovery archives exhausted deliveries before acknowledging them.
package recovery

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var archived = promauto.NewCounterVec(prometheus.CounterOpts{Name: "megachat_dead_letters_total", Help: "Messages durably archived after processing failures."}, []string{"consumer"})
var archiveErrors = promauto.NewCounterVec(prometheus.CounterOpts{Name: "megachat_dead_letter_errors_total", Help: "Failed dead-letter archive attempts."}, []string{"consumer"})

type Entry struct {
	Subject  string    `json:"subject"`
	Data     []byte    `json:"data"` // base64 preserves malformed JSON as well as valid payloads
	Stream   string    `json:"stream"`
	Sequence uint64    `json:"sequence"`
	Consumer string    `json:"consumer"`
	Error    string    `json:"error"`
	FailedAt time.Time `json:"failed_at"`
}

func Setup(ctx context.Context, js jetstream.JetStream, replicas int) error {
	_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "DEAD_LETTERS", Subjects: []string{"dead.>"}, Storage: jetstream.FileStorage, Replicas: replicas, MaxAge: 30 * 24 * time.Hour, Retention: jetstream.LimitsPolicy})
	return err
}

// Consumers must use MaxDeliver=-1. The application retry budget determines
// archival; an unavailable archive must never silently exhaust broker retries.
func Failed(js jetstream.JetStream, msg jetstream.Msg, budget int, cause error) error {
	meta, err := msg.Metadata()
	if err != nil {
		return err
	}
	if budget < 1 {
		budget = 5
	}
	if meta.NumDelivered < uint64(budget) {
		return msg.NakWithDelay(time.Second)
	}
	entry := Entry{Subject: msg.Subject(), Data: msg.Data(), Stream: meta.Stream, Sequence: meta.Sequence.Stream, Consumer: meta.Consumer, Error: cause.Error(), FailedAt: time.Now().UTC()}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = js.Publish(ctx, "dead."+meta.Consumer, data, jetstream.WithMsgID(fmt.Sprintf("%s:%s:%d", meta.Stream, meta.Consumer, meta.Sequence.Stream)))
	if err != nil {
		archiveErrors.WithLabelValues(meta.Consumer).Inc()
		_ = msg.NakWithDelay(5 * time.Second)
		return err
	}
	archived.WithLabelValues(meta.Consumer).Inc()
	return msg.DoubleAck(ctx)
}
