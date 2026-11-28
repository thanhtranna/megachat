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

	chathandler "github.com/megachat/megachat/internal/chat/handler"
	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/chat/service"
	"github.com/megachat/megachat/internal/common/auth"
	"github.com/megachat/megachat/internal/common/config"
	"github.com/megachat/megachat/internal/common/infra"
	"github.com/megachat/megachat/internal/common/intauth"
	"github.com/megachat/megachat/internal/common/logger"
	"github.com/megachat/megachat/internal/common/metrics"
	commonmw "github.com/megachat/megachat/internal/common/middleware"
	"github.com/megachat/megachat/internal/common/recovery"
	"github.com/megachat/megachat/internal/common/tracing"
)

func main() {
	cfg := config.Load()
	log := logger.New("chat-service", cfg.Service.Environment, cfg.Telemetry.LogLevel)
	if err := cfg.Validate(); err != nil {
		log.Fatal().Err(err).Msg("invalid configuration")
	}
	shutdownTrace, traceErr := tracing.InitTracer(context.Background(), "chat-service", cfg.Telemetry.OTLPEndpoint, cfg.Telemetry.SampleRate)
	if traceErr != nil {
		log.Warn().Err(traceErr).Msg("tracing initialization failed")
	} else {
		defer shutdownTrace()
	}

	log.Info().Msg("starting chat-service")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// ── ScyllaDB ─────────────────────────────────────────────────────────────
	if err := repository.Migrate(cfg.ScyllaDB.Hosts, cfg.ScyllaDB.Keyspace); err != nil {
		log.Fatal().Err(err).Msg("scylladb migration failed")
	}
	scyllaSession, err := infra.InitScylla(cfg.ScyllaDB, log)
	if err != nil {
		log.Fatal().Err(err).Msg("scylladb init failed")
	}
	defer scyllaSession.Close()

	// ── Redis ────────────────────────────────────────────────────────────────
	rdb, err := infra.InitRedis(cfg.Redis, log)
	if err != nil {
		log.Fatal().Err(err).Msg("redis init failed")
	}
	defer func() { _ = rdb.Close() }()

	// ── NATS JetStream ────────────────────────────────────────────────────────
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

	replicas := infra.StreamReplicas(cfg.NATS, cfg.Service.Environment)
	streamCtx, streamCancel := context.WithTimeout(ctx, 10*time.Second)
	defer streamCancel()
	if _, err := js.CreateOrUpdateStream(streamCtx, jetstream.StreamConfig{
		Name:      "CHAT",
		Subjects:  []string{"chat.room.>"},
		Storage:   jetstream.FileStorage,
		MaxBytes:  max(1048576, cfg.NATS.MaxStreamBytes),
		Discard:   jetstream.DiscardNew,
		MaxAge:    24 * time.Hour,
		Replicas:  replicas,
		Retention: jetstream.LimitsPolicy,
	}); err != nil {
		log.Fatal().Err(err).Msg("create CHAT stream failed")
	}

	if _, err := js.CreateOrUpdateStream(streamCtx, jetstream.StreamConfig{
		Name:      "PUSH",
		Subjects:  []string{"push.deliver.>"},
		Storage:   jetstream.FileStorage,
		MaxBytes:  max(1048576, cfg.NATS.MaxStreamBytes),
		Discard:   jetstream.DiscardNew,
		MaxAge:    24 * time.Hour,
		Replicas:  replicas,
		Retention: jetstream.WorkQueuePolicy,
	}); err != nil {
		log.Fatal().Err(err).Msg("create PUSH stream failed")
	}

	// ── Repositories & Service ────────────────────────────────────────────────
	msgRepo := repository.NewScyllaMessageRepo(scyllaSession)
	roomRepo := repository.NewScyllaRoomRepo(scyllaSession)
	cachedMsgRepo := repository.NewCacheDecorator(msgRepo, rdb, 5*time.Minute)
	chatSvc := service.NewChatService(cachedMsgRepo, roomRepo, js, log)

	// ── NATS consumer ─────────────────────────────────────────────────────────
	cons, err := js.CreateOrUpdateConsumer(ctx, "CHAT", jetstream.ConsumerConfig{
		Name:          "chat-service",
		Durable:       "chat-service",
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxDeliver:    -1,
		AckWait:       cfg.NATS.AckWait,
		MaxAckPending: 128,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("failed to create NATS consumer")
	}

	consCtx, err := cons.Consume(func(msg jetstream.Msg) {
		processCtx, pCancel := context.WithTimeout(tracing.Extract(context.Background(), msg.Headers()), 5*time.Second)
		defer pCancel()
		if err := chatSvc.ProcessIncomingMessage(processCtx, msg.Data()); err != nil {
			log.Error().Err(err).Msg("message processing failed")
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
		log.Fatal().Err(err).Msg("failed to start NATS consumer")
	}
	defer consCtx.Stop()

	// ── HTTP server ───────────────────────────────────────────────────────────
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		rdbErr := rdb.Ping(r.Context()).Err()
		natsOk := nc.IsConnected()
		status := "ok"
		if rdbErr != nil || !natsOk {
			status = "degraded"
			w.WriteHeader(http.StatusServiceUnavailable)
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  status,
			"service": "chat-service",
			"redis":   rdbErr == nil,
			"nats":    natsOk,
		})
	})
	protect := intauth.Middleware(cfg.Service.InternalAuthToken)
	chathandler.NewChatHandler(chatSvc, log, auth.NewService(cfg.Auth.JWTSecret, cfg.Auth.JWTExpiry, cfg.Auth.RefreshExpiry).WithSessions(auth.RedisSessions{Client: rdb})).WithSync(repository.ScyllaSyncRepo{DB: scyllaSession}).RegisterRoutesWith(mux, protect)

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Service.HTTPPort),
		Handler:           tracing.HTTP(commonmw.CORS(mux)),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Info().Int("port", cfg.Service.HTTPPort).Msg("chat-service started")
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("http server failed")
		}
	}()

	<-stop
	log.Info().Msg("shutting down chat-service...")

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutCancel()
	_ = server.Shutdown(shutCtx)

	log.Info().Msg("chat-service stopped")
}
