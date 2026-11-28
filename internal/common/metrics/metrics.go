package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// Gateway metrics
	ActiveConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "megachat_gateway_active_connections",
		Help: "Current number of active WebSocket connections",
	})

	ConnectionsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "megachat_gateway_connections_total",
		Help: "Total WebSocket connections by status",
	}, []string{"status"}) // status: accepted, rejected, closed

	// Message metrics
	MessagesReceived = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "megachat_messages_received_total",
		Help: "Total messages received by type",
	}, []string{"type"}) // type: text, media, typing, read_receipt

	MessagesDelivered = promauto.NewCounter(prometheus.CounterOpts{
		Name: "megachat_messages_delivered_total",
		Help: "Legacy broker dispatch count; not confirmed client delivery",
	})

	MessageLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "megachat_message_latency_seconds",
		Help:    "End-to-end message delivery latency",
		Buckets: []float64{.001, .002, .005, .01, .025, .05, .1, .25, .5, 1},
	}, []string{"phase"}) // phase: gateway, bus, persist, deliver

	// NATS metrics
	NATSPublishErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "megachat_nats_publish_errors_total",
		Help: "Total NATS publish failures",
	})

	NATSConsumeErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "megachat_nats_consume_errors_total",
		Help: "Total NATS consume failures",
	})

	NATSPendingMessages = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "megachat_nats_pending_messages",
		Help: "Messages pending in NATS consumer",
	})

	// Storage metrics
	ScyllaLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "megachat_scylla_latency_seconds",
		Help:    "ScyllaDB query latency",
		Buckets: []float64{.0005, .001, .002, .005, .01, .025, .05, .1},
	}, []string{"operation"}) // operation: insert_msg, get_history, get_room

	RedisLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "megachat_redis_latency_seconds",
		Help:    "Redis operation latency",
		Buckets: []float64{.0001, .0005, .001, .002, .005, .01},
	}, []string{"operation"}) // operation: get, set, publish, subscribe

	// Presence metrics
	OnlineUsers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "megachat_presence_online_users",
		Help: "Current number of online users",
	})

	PresenceUpdates = promauto.NewCounter(prometheus.CounterOpts{
		Name: "megachat_presence_updates_total",
		Help: "Total presence status updates processed",
	})

	// Push metrics
	PushFanoutSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "megachat_push_fanout_size",
		Help:    "Number of recipients per message fanout",
		Buckets: []float64{1, 5, 10, 50, 100, 500, 1000, 5000, 10000},
	})

	PushDeliveryErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "megachat_push_delivery_errors_total",
		Help: "Total push delivery failures",
	})

	// Slow consumer drops: client send buffer was full (or connection closed) when
	// the hub tried to enqueue a message. Spikes indicate degraded delivery.
	SlowConsumerDrops = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "megachat_gateway_slow_consumer_drops_total",
		Help: "Messages dropped because the receiver was slow or closed",
	}, []string{"path"}) // path: broadcast, user, fanout
)

// Handler returns the Prometheus HTTP handler for /metrics endpoint.
func Handler() http.Handler {
	return promhttp.Handler()
}
