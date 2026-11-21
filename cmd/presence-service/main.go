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

	"github.com/megachat/megachat/internal/common/config"
	"github.com/megachat/megachat/internal/common/infra"
	"github.com/megachat/megachat/internal/common/intauth"
	"github.com/megachat/megachat/internal/common/logger"
	"github.com/megachat/megachat/internal/common/metrics"
	commonmw "github.com/megachat/megachat/internal/common/middleware"
	"github.com/megachat/megachat/internal/common/tracing"
	"github.com/megachat/megachat/internal/presence/handler"
	"github.com/megachat/megachat/internal/presence/service"
)

func main() {
	cfg := config.Load()
	log := logger.New("presence-service", cfg.Service.Environment, cfg.Telemetry.LogLevel)
	if err := cfg.Validate(); err != nil {
		log.Fatal().Err(err).Msg("invalid configuration")
	}
	shutdownTrace, traceErr := tracing.InitTracer(context.Background(), "presence-service", cfg.Telemetry.OTLPEndpoint, cfg.Telemetry.SampleRate)
	if traceErr != nil {
		log.Warn().Err(traceErr).Msg("tracing initialization failed")
	} else {
		defer shutdownTrace()
	}

	log.Info().Msg("starting presence-service")

	serverID := cfg.Service.ServerID
	log.Info().Str("server_id", serverID).Msg("presence pod identity")

	// ── Redis ────────────────────────────────────────────────────────────────
	rdb, err := infra.InitRedis(cfg.Redis, log)
	if err != nil {
		log.Error().Err(err).Msg("redis unavailable — presence will not persist across restarts")
	}

	// ── NATS ─────────────────────────────────────────────────────────────────
	nc, err := infra.InitNATSCore(cfg.NATS, log)
	if err != nil {
		log.Error().Err(err).Msg("nats unavailable — cross-pod presence sync disabled")
	}

	// ── Presence service ──────────────────────────────────────────────────────
	opts := []service.Option{}
	if nc != nil {
		opts = append(opts, service.WithNATS(nc, serverID))
	}
	if rdb != nil {
		opts = append(opts, service.WithRedis(rdb))
	}

	presenceSvc := service.NewPresenceService(log, 90*time.Second, opts...)

	// Restore state from Redis before accepting traffic.
	if rdb != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := presenceSvc.LoadFromRedis(ctx); err != nil {
			log.Error().Err(err).Msg("failed to restore presence state from redis")
		}
		cancel()
	}

	// Start NATS cross-pod subscription.
	natsSub, err := presenceSvc.StartNATSSubscription()
	if err != nil {
		log.Error().Err(err).Msg("failed to start nats presence subscription")
	}

	// ── HTTP server ───────────────────────────────────────────────────────────
	mux := http.NewServeMux()
	presenceHandler := handler.NewPresenceHandler(presenceSvc, log)
	presenceHandler.RegisterRoutesWith(mux, intauth.Middleware(cfg.Service.InternalAuthToken))

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		natsOk := nc != nil && nc.IsConnected()
		rdbOk := rdb != nil && rdb.Ping(r.Context()).Err() == nil
		stats := presenceSvc.Stats()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":    "ok",
			"service":   "presence-service",
			"server_id": serverID,
			"online":    stats["online_count"],
			"tracked":   stats["total_tracked"],
			"nats":      natsOk,
			"redis":     rdbOk,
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
		log.Info().Int("port", cfg.Service.HTTPPort).Msg("presence-service started")
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("presence-service failed")
		}
	}()

	<-stop
	log.Info().Msg("shutting down presence-service...")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)

	if natsSub != nil {
		_ = natsSub.Unsubscribe()
	}
	if nc != nil {
		_ = nc.Drain()
	}
	if rdb != nil {
		_ = rdb.Close()
	}

	log.Info().Msg("presence-service stopped")
}
