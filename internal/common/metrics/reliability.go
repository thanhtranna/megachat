package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	PersistenceAttempts = promauto.NewCounterVec(prometheus.CounterOpts{Name: "megachat_persistence_attempts_total", Help: "Persistence attempts, including retries, by outcome."}, []string{"outcome"})
	PersistenceLag      = promauto.NewHistogram(prometheus.HistogramOpts{Name: "megachat_acceptance_to_persistence_seconds", Help: "Creation/acceptance timestamp to committed storage, including queue and retry delay.", Buckets: []float64{.01, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 300}})
	ReceiptProgress     = promauto.NewCounterVec(prometheus.CounterOpts{Name: "megachat_receipt_progress_total", Help: "Monotonic cumulative recipient cursor advances, not number of messages delivered."}, []string{"kind"})
	ReceiptLag          = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "megachat_recipient_ack_seconds", Help: "Acceptance to observed advancing client receipt; excludes recipients who never acknowledge.", Buckets: []float64{.1, .5, 1, 2, 5, 10, 30, 60, 300, 3600}}, []string{"kind"})
	SyncRequests        = promauto.NewCounterVec(prometheus.CounterOpts{Name: "megachat_sync_requests_total", Help: "Commit-cursor sync requests by outcome."}, []string{"outcome"})
	SyncLag             = promauto.NewHistogram(prometheus.HistogramOpts{Name: "megachat_sync_remaining_messages", Help: "Committed messages remaining after a catch-up page.", Buckets: []float64{0, 1, 10, 100, 1000, 10000, 100000}})
	AdmissionRejected   = promauto.NewCounterVec(prometheus.CounterOpts{Name: "megachat_admission_rejected_total", Help: "Sends rejected before acceptance due to overload or unknown dependency health."}, []string{"reason"})
	InflightSends       = promauto.NewGauge(prometheus.GaugeOpts{Name: "megachat_inflight_sends", Help: "Gateway send operations currently admitted."})
	ConsumerLag         = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "megachat_consumer_backlog", Help: "Pending plus unacknowledged deliveries."}, []string{"consumer"})
)
