package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/megachat/megachat/internal/common/tracing"
	"go.opentelemetry.io/otel/trace"

	natsgo "github.com/nats-io/nats.go"
	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/metrics"
)

// PushService handles message fan-out delivery to gateway pods.
//
// Fan-out strategy (adaptive by room size):
//   - Direct  (≤50 members):    one task covers all recipients; one room publish
//   - Batched (50–10K members): recipients chunked in 50-unit tasks; parallel publish
//   - Tiered  (>10K members):   same as batched today; future: per-gateway grouping
//     via Redis affinity map (gw:user:{userID} → gatewayID).
//
// Delivery flow:
//
//	JetStream push.deliver.{roomID}
//	  → pushSvc.Deliver()
//	  → worker pool → processTask()
//	  → nc.Publish("deliver.room.{roomID}", gatewayEnvelope)
//	  → every gateway pod receives it, filters by local connections, writes to WS
//
// Hot path target: <2 ms per delivery task.
type PushService struct {
	workers int
	taskCh  chan *deliveryTask
	log     zerolog.Logger

	nc *natsgo.Conn // nil when NATS not configured

	delivered atomic.Int64
	failed    atomic.Int64
	inFlight  atomic.Int64
}

// PushEnvelope is the message consumed from NATS push.deliver.{roomID}.
// Published by chat-service after persisting the message.
type PushEnvelope struct {
	MessageID    string          `json:"msg_id"`
	RoomID       string          `json:"room_id"`
	SenderID     string          `json:"sender_id"`
	RecipientIDs []string        `json:"recipient_ids"`
	Content      json.RawMessage `json:"message"`
	Priority     string          `json:"priority"`
}

// gatewayEnvelope is the message published to deliver.room.{roomID}.
// Consumed by every gateway pod via SubscribeRoomBroadcast.
type gatewayEnvelope struct {
	RoomID       string          `json:"room_id"`
	SenderConnID string          `json:"sender_conn_id"` // empty — push-service doesn't track this
	RecipientIDs []string        `json:"recipient_ids"`
	Message      json.RawMessage `json:"message"`
}

type deliveryTask struct {
	envelope  *PushEnvelope
	targetIDs []string // subset of RecipientIDs for this batch
}

type FanoutStrategy string

const (
	StrategyDirect  FanoutStrategy = "direct"
	StrategyBatched FanoutStrategy = "batched"
	StrategyTiered  FanoutStrategy = "tiered"

	batchSize      = 50
	taskBufferSize = 1024
)

// ── Constructor & options ─────────────────────────────────────────────────────

// Option configures optional integrations on PushService.
type Option func(*PushService)

// WithNATS enables NATS-based delivery to gateway pods.
func WithNATS(nc *natsgo.Conn) Option {
	return func(ps *PushService) {
		ps.nc = nc
	}
}

func NewPushService(workers int, log zerolog.Logger, opts ...Option) *PushService {
	ps := &PushService{
		workers: workers,
		taskCh:  make(chan *deliveryTask, taskBufferSize),
		log:     log,
	}
	for _, opt := range opts {
		opt(ps)
	}

	for i := range workers {
		go ps.worker(i)
	}

	ps.log.Info().Int("workers", workers).Msg("push delivery engine started")
	return ps
}

// ── Public API ────────────────────────────────────────────────────────────────

// Deliver accepts a push envelope and dispatches it using the appropriate strategy.
func (ps *PushService) Deliver(envelope *PushEnvelope) error {
	n := len(envelope.RecipientIDs)
	if n == 0 {
		return fmt.Errorf("no recipients")
	}

	metrics.PushFanoutSize.Observe(float64(n))

	switch selectStrategy(n) {
	case StrategyDirect:
		return ps.deliverDirect(envelope)
	case StrategyBatched:
		return ps.deliverBatched(envelope)
	default: // StrategyTiered
		return ps.deliverTiered(envelope)
	}
}

// Stats returns a current snapshot of engine metrics.
func (ps *PushService) Stats() map[string]any {
	return map[string]any{
		"workers":       ps.workers,
		"delivered":     ps.delivered.Load(),
		"failed":        ps.failed.Load(),
		"in_flight":     ps.inFlight.Load(),
		"queue_len":     len(ps.taskCh),
		"queue_cap":     cap(ps.taskCh),
		"queue_usage_%": float64(len(ps.taskCh)) / float64(cap(ps.taskCh)) * 100,
		"nats_ok":       ps.nc != nil && ps.nc.IsConnected(),
	}
}

// ── Fan-out strategies ────────────────────────────────────────────────────────

func selectStrategy(recipientCount int) FanoutStrategy {
	switch {
	case recipientCount <= batchSize:
		return StrategyDirect
	case recipientCount <= 10_000:
		return StrategyBatched
	default:
		return StrategyTiered
	}
}

// deliverDirect enqueues a single task covering all recipients (≤50).
func (ps *PushService) deliverDirect(envelope *PushEnvelope) error {
	return ps.enqueue(&deliveryTask{envelope: envelope, targetIDs: envelope.RecipientIDs})
}

// deliverBatched splits recipients into batchSize tasks for parallel dispatch.
func (ps *PushService) deliverBatched(envelope *PushEnvelope) error {
	ids := envelope.RecipientIDs
	var (
		firstErr error
		mu       sync.Mutex
	)

	for i := 0; i < len(ids); i += batchSize {
		end := min(i+batchSize, len(ids))
		if err := ps.enqueue(&deliveryTask{envelope: envelope, targetIDs: ids[i:end]}); err != nil {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
		}
	}

	return firstErr
}

// deliverTiered handles mega-channels (>10K members).
// Today it falls back to batched delivery. The full implementation groups
// recipients by their connected gateway pod (via Redis gw:user:{userID} lookup)
// and publishes one deliver.gateway.{id} message per gateway, reducing
// redundant fan-out across pods.
func (ps *PushService) deliverTiered(envelope *PushEnvelope) error {
	ps.log.Debug().
		Str("room_id", envelope.RoomID).
		Int("recipients", len(envelope.RecipientIDs)).
		Msg("tiered fanout via batched broadcast")
	return ps.deliverBatched(envelope)
}

// ── Worker pool ───────────────────────────────────────────────────────────────

func (ps *PushService) enqueue(task *deliveryTask) error {
	select {
	case ps.taskCh <- task:
		return nil
	default:
		ps.failed.Add(int64(len(task.targetIDs)))
		metrics.PushDeliveryErrors.Inc()
		return fmt.Errorf("delivery queue full")
	}
}

func (ps *PushService) worker(_ int) {
	for task := range ps.taskCh {
		ps.inFlight.Add(1)
		ps.processTask(task)
		ps.inFlight.Add(-1)
	}
}

// processTask publishes a single gateway delivery message to deliver.room.{roomID}.
// Every gateway pod subscribes to deliver.room.> and delivers to locally connected
// users from the RecipientIDs list.
func (ps *PushService) processTask(task *deliveryTask) {
	n := int64(len(task.targetIDs))

	if ps.nc != nil {
		env := gatewayEnvelope{
			RoomID:       task.envelope.RoomID,
			RecipientIDs: task.targetIDs,
			Message:      task.envelope.Content,
		}
		data, err := json.Marshal(env)
		if err == nil {
			err = ps.nc.Publish("deliver.room."+task.envelope.RoomID, data)
		}

		if err != nil {
			ps.log.Error().Err(err).Str("room_id", task.envelope.RoomID).Msg("gateway delivery failed")
			ps.failed.Add(n)
			metrics.PushDeliveryErrors.Inc()
			return
		}
	}

	ps.delivered.Add(n)
	metrics.MessagesDelivered.Add(float64(n))
}

// DeliverConfirmed returns only after NATS has processed the fanout publishes.
// This confirms broker dispatch, not client receipt (recorded via receipt APIs).
func (ps *PushService) DeliverConfirmed(envelope *PushEnvelope) error {
	return ps.DeliverConfirmedContext(context.Background(), envelope)
}
func (ps *PushService) DeliverConfirmedContext(ctx context.Context, envelope *PushEnvelope) (err error) {
	ctx, span := tracing.Start(ctx, "push dispatch", trace.SpanKindProducer)
	defer func() { tracing.End(span, err) }()
	if envelope.RoomID == "" || envelope.MessageID == "" || !json.Valid(envelope.Content) {
		return fmt.Errorf("invalid push envelope")
	}

	if len(envelope.RecipientIDs) == 0 {
		return nil
	}

	if ps.nc == nil || !ps.nc.IsConnected() {
		return fmt.Errorf("NATS unavailable")
	}

	for i := 0; i < len(envelope.RecipientIDs); i += batchSize {
		end := min(i+batchSize, len(envelope.RecipientIDs))
		data, err := json.Marshal(gatewayEnvelope{RoomID: envelope.RoomID, RecipientIDs: envelope.RecipientIDs[i:end], Message: envelope.Content})
		if err != nil {
			return err
		}

		if err = ps.nc.PublishMsg(&natsgo.Msg{Subject: "deliver.room." + envelope.RoomID, Data: data, Header: tracing.Headers(ctx)}); err != nil {
			return err
		}
	}
	if err := ps.nc.FlushTimeout(3 * time.Second); err != nil {
		return err
	}

	ps.delivered.Add(int64(len(envelope.RecipientIDs)))
	return nil
}
