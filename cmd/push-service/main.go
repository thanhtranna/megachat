package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/megachat/megachat/internal/common/config"
	"github.com/megachat/megachat/internal/common/infra"
	"github.com/megachat/megachat/internal/common/intauth"
	"github.com/megachat/megachat/internal/common/logger"
	"github.com/megachat/megachat/internal/common/metrics"
	commonmw "github.com/megachat/megachat/internal/common/middleware"
	"github.com/megachat/megachat/internal/common/recovery"
	"github.com/megachat/megachat/internal/common/tracing"
	"github.com/megachat/megachat/internal/push/handler"
	"github.com/megachat/megachat/internal/push/service"
)

func main() {
	cfg := config.Load()
	log := logger.New("push-service", cfg.Service.Environment, cfg.Telemetry.LogLevel)
	if err := cfg.Validate(); err != nil {
		log.Fatal().Err(err).Msg("invalid configuration")
	}
	shutdownTrace, traceErr := tracing.InitTracer(context.Background(), "push-service", cfg.Telemetry.OTLPEndpoint, cfg.Telemetry.SampleRate)
	if traceErr != nil {
		log.Warn().Err(traceErr).Msg("tracing initialization failed")
	} else {
		defer shutdownTrace()
	}

	log.Info().Msg("starting push-service")

	workers := cfg.Service.PushWorkers
	log.Info().Int("workers", workers).Msg("push worker pool size")

	// ── NATS ──────────────────────────────────────────────────────────────────
	nc, js, err := infra.InitNATS(cfg.NATS, log)
	if err != nil {
		log.Fatal().Err(err).Msg("nats init failed")
	}
	defer func() { _ = nc.Drain() }()
	recoveryCtx, recoveryCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := recovery.Setup(recoveryCtx, js, infra.StreamReplicas(cfg.NATS, cfg.Service.Environment)); err != nil {
		log.Fatal().Err(err).Msg("dead-letter stream unavailable")
	}
	recoveryCancel()

	streamCtx, streamCancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, err = js.CreateOrUpdateStream(streamCtx, jetstream.StreamConfig{
		Name:      "PUSH",
		Subjects:  []string{"push.deliver.>"},
		Storage:   jetstream.FileStorage,
		MaxBytes:  max(1048576, cfg.NATS.MaxStreamBytes),
		Discard:   jetstream.DiscardNew,
		MaxAge:    24 * time.Hour,
		Replicas:  infra.StreamReplicas(cfg.NATS, cfg.Service.Environment),
		Retention: jetstream.WorkQueuePolicy,
	})
	streamCancel()
	if err != nil {
		log.Fatal().Err(err).Msg("create PUSH stream failed")
	}

	// ── Push service ──────────────────────────────────────────────────────────
	pushSvc := service.NewPushService(workers, log, service.WithNATS(nc))

	// ── NATS JetStream consumer ───────────────────────────────────────────────
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cons, err := js.CreateOrUpdateConsumer(ctx, "PUSH", jetstream.ConsumerConfig{
		Name:          "push-service",
		Durable:       "push-service",
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxDeliver:    -1,
		AckWait:       cfg.NATS.AckWait,
		MaxAckPending: 128,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("failed to create NATS push consumer")
	}

	consCtx, err := cons.Consume(func(msg jetstream.Msg) {
		var envelope service.PushEnvelope
		if err := json.Unmarshal(msg.Data(), &envelope); err != nil {
			log.Error().Err(err).Msg("invalid push envelope — terminating message")
			if archiveErr := recovery.Failed(js, msg, 1, err); archiveErr != nil {
				log.Error().Err(archiveErr).Msg("dead-letter recovery failed")
			}
			return
		}

		if err := pushSvc.DeliverConfirmedContext(tracing.Extract(context.Background(), msg.Headers()), &envelope); err != nil {
			log.Error().Err(err).Str("msg_id", envelope.MessageID).Msg("delivery dispatch failed")
			if archiveErr := recovery.Failed(js, msg, cfg.NATS.MaxDeliver, err); archiveErr != nil {
				log.Error().Err(archiveErr).Msg("dead-letter recovery failed")
			}
			return
		}

		func() {
			if err := msg.Ack(); err != nil {
				log.Warn().Err(err).Msg("ack failed; delivery may repeat")
			}
		}()
	}, jetstream.PullMaxMessagesWithBytesLimit(128, 8<<20))
	if err != nil {
		log.Fatal().Err(err).Msg("failed to start NATS push consumer")
	}
	defer consCtx.Stop()

	// ── HTTP server ───────────────────────────────────────────────────────────
	pushHandler := handler.NewPushHandler(pushSvc, log)
	mux := http.NewServeMux()
	pushHandler.RegisterRoutesWith(mux, intauth.Middleware(cfg.Service.InternalAuthToken))

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		stats := pushSvc.Stats()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":    "ok",
			"service":   "push-service",
			"delivered": stats["delivered"],
			"in_flight": stats["in_flight"],
			"queue_pct": stats["queue_usage_%"],
			"nats":      nc.IsConnected(),
		})
	})
	mux.Handle("GET /metrics", metrics.Handler())

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Service.HTTPPort),
		Handler:           tracing.HTTP(commonmw.CORS(mux)),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Info().Int("port", cfg.Service.HTTPPort).Int("workers", workers).Msg("push-service started")
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("push-service failed")
		}
	}()

	<-stop
	log.Info().Msg("shutting down push-service...")

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutCancel()
	_ = server.Shutdown(shutCtx)

	log.Info().Msg("push-service stopped")
}
