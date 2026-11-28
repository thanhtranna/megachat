// Package nats provides the NATS publisher and delivery subscriber for the gateway.
// Publisher: client messages → JetStream "chat.room.{roomID}"
// Subscriber: push envelopes  ← core NATS "deliver.gateway.{gatewayID}"
package nats

import (
	"context"
	"encoding/json"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel/trace"

	"github.com/megachat/megachat/internal/common/metrics"
	"github.com/megachat/megachat/internal/common/tracing"
	"github.com/megachat/megachat/internal/gateway/ws"
)

// Publisher implements handler.MessagePublisher using JetStream.
// Messages are published to the CHAT stream (chat.room.{roomID}) for
// at-least-once, ordered delivery to the chat-service consumer group.
type Publisher struct {
	js jetstream.JetStream
}

func NewPublisher(js jetstream.JetStream) *Publisher {
	return &Publisher{js: js}
}

func (p *Publisher) PublishMessage(ctx context.Context, roomID string, data []byte) (err error) {
	ctx, span := tracing.Start(ctx, "chat publish", trace.SpanKindProducer)
	defer func() { tracing.End(span, err) }()
	var msg struct {
		ID string `json:"msg_id"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return err
	}

	_, err = p.js.PublishMsg(ctx, &natsgo.Msg{Subject: "chat.room." + roomID, Data: data, Header: tracing.Headers(ctx)}, jetstream.WithMsgID(roomID+":"+msg.ID))
	return err
}

// pushEnvelope is the message format published by the push-service to
// "deliver.gateway.{gatewayID}". It carries the final recipients and
// the ready-to-send message payload.
type pushEnvelope struct {
	RecipientIDs []string        `json:"recipient_ids"`
	Message      json.RawMessage `json:"message"`
	RoomID       string          `json:"room_id"`
}

// Subscriber listens on "deliver.gateway.{gatewayID}" and fans out
// incoming push envelopes to locally connected users via the hub.
type Subscriber struct {
	nc  *natsgo.Conn
	hub *ws.Hub
	log zerolog.Logger
}

func NewSubscriber(nc *natsgo.Conn, hub *ws.Hub, log zerolog.Logger) *Subscriber {
	return &Subscriber{nc: nc, hub: hub, log: log}
}

// Subscribe starts listening for push deliveries addressed to this gateway instance.
// Returns the subscription so the caller can Unsubscribe on shutdown.
func (s *Subscriber) Subscribe(gatewayID string) (*natsgo.Subscription, error) {
	subject := "deliver.gateway." + gatewayID
	s.log.Info().Str("subject", subject).Msg("subscribing to push deliveries")

	return s.nc.Subscribe(subject, func(msg *natsgo.Msg) {
		_, span := tracing.Start(tracing.Extract(context.Background(), msg.Header), "gateway delivery", trace.SpanKindConsumer)
		defer span.End()
		var env pushEnvelope
		if err := json.Unmarshal(msg.Data, &env); err != nil {
			s.log.Error().Err(err).Msg("invalid push envelope")
			return
		}

		// Wrap in the server message envelope that clients expect.
		clientMsg, err := json.Marshal(map[string]any{
			"type":    "message",
			"payload": env.Message,
		})
		if err != nil {
			return
		}

		for _, userID := range env.RecipientIDs {
			if delivered := s.hub.SendToUser(userID, clientMsg); delivered == 0 {
				metrics.SlowConsumerDrops.WithLabelValues("fanout").Inc()
			}
		}
	})
}

// SubscribeRoomBroadcast subscribes to "deliver.room.>" so any gateway pod
// can deliver a room broadcast regardless of pod affinity. Used as a fallback
// when per-gateway routing is not configured.
func (s *Subscriber) SubscribeRoomBroadcast() (*natsgo.Subscription, error) {
	s.log.Info().Msg("subscribing to room broadcasts deliver.room.>")

	return s.nc.Subscribe("deliver.room.>", func(msg *natsgo.Msg) {
		_, span := tracing.Start(tracing.Extract(context.Background(), msg.Header), "gateway delivery", trace.SpanKindConsumer)
		defer span.End()
		var env struct {
			RoomID       string          `json:"room_id"`
			SenderConnID string          `json:"sender_conn_id"`
			RecipientIDs []string        `json:"recipient_ids"`
			Message      json.RawMessage `json:"message"`
		}
		if err := json.Unmarshal(msg.Data, &env); err != nil {
			s.log.Error().Err(err).Msg("invalid room broadcast envelope")
			return
		}

		clientMsg, err := json.Marshal(map[string]any{
			"type":    "message",
			"payload": env.Message,
		})
		if err != nil {
			return
		}

		if len(env.RecipientIDs) > 0 {
			for _, userID := range env.RecipientIDs {
				s.hub.SendToUser(userID, clientMsg)
			}
		} else {
			s.hub.BroadcastToRoom(env.RoomID, clientMsg, env.SenderConnID)
		}
	})
}
