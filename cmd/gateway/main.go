package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"github.com/megachat/megachat/internal/common/tracing"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/megachat/megachat/internal/common/auth"
	"github.com/megachat/megachat/internal/common/backpressure"
	"github.com/megachat/megachat/internal/common/config"
	"github.com/megachat/megachat/internal/common/infra"
	"github.com/megachat/megachat/internal/common/logger"
	"github.com/megachat/megachat/internal/common/metrics"
	"github.com/megachat/megachat/internal/gateway/handler"
	"github.com/megachat/megachat/internal/gateway/middleware"
	gwnat "github.com/megachat/megachat/internal/gateway/nats"
	"github.com/megachat/megachat/internal/gateway/ws"
)

//go:embed static/testui.html
var testuiHTML []byte

func main() {
	cfg := config.Load()
	log := logger.New("gateway", cfg.Service.Environment, cfg.Telemetry.LogLevel)
	if err := cfg.Validate(); err != nil {
		log.Fatal().Err(err).Msg("invalid configuration")
	}
	shutdownTrace, traceErr := tracing.InitTracer(context.Background(), "gateway", cfg.Telemetry.OTLPEndpoint, cfg.Telemetry.SampleRate)
	if traceErr != nil {
		log.Warn().Err(traceErr).Msg("tracing initialization failed")
	} else {
		defer shutdownTrace()
	}

	log.Info().
		Int("http_port", cfg.Service.HTTPPort).
		Int("max_connections", cfg.Gateway.MaxConnections).
		Msg("starting gateway")

	// ── Core dependencies ─────────────────────────────────────────────────────
	authSvc := auth.NewService(cfg.Auth.JWTSecret, cfg.Auth.JWTExpiry, cfg.Auth.RefreshExpiry)
	rdb, redisErr := infra.InitRedis(cfg.Redis, log)
	if redisErr != nil {
		log.Fatal().Err(redisErr).Msg("session store unavailable")
	}
	defer func() { _ = rdb.Close() }()
	authSvc.WithSessions(auth.RedisSessions{Client: rdb})
	hub := ws.NewHub(log)

	// ── ScyllaDB (user auth) ──────────────────────────────────────────────────
	scylla, scyllaErr := infra.InitScylla(cfg.ScyllaDB, log)
	if scyllaErr != nil {
		log.Error().Err(scyllaErr).Msg("scylladb unavailable — auth endpoints disabled")
	}

	// ── NATS ──────────────────────────────────────────────────────────────────
	nc, js, err := infra.InitNATS(cfg.NATS, log)
	if err != nil {
		// Gateway can degrade without NATS (no message persistence), but log loudly.
		log.Error().Err(err).Msg("nats unavailable — messages will not be persisted")
	}

	if js != nil {
		streamCtx, streamCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = js.CreateOrUpdateStream(streamCtx, jetstream.StreamConfig{
			Name:      "CHAT",
			Subjects:  []string{"chat.room.>"},
			Storage:   jetstream.FileStorage,
			MaxBytes:  max(1048576, cfg.NATS.MaxStreamBytes),
			Discard:   jetstream.DiscardNew,
			MaxAge:    24 * time.Hour,
			Replicas:  infra.StreamReplicas(cfg.NATS, cfg.Service.Environment),
			Retention: jetstream.LimitsPolicy,
		})
		streamCancel()
		if err != nil {
			log.Error().Err(err).Msg("create CHAT stream failed")
		}
	}

	var pub handler.MessagePublisher
	if js != nil {
		pub = gwnat.NewPublisher(js)
	}

	// Gateway ID used to scope the delivery subscription to this pod.
	gatewayID := cfg.Service.ServerID

	pressureCtx, pressureCancel := context.WithCancel(context.Background())
	defer pressureCancel()
	maxBacklog := cfg.Gateway.MaxBacklog
	if maxBacklog < 1 {
		maxBacklog = 10000
	}
	gate := backpressure.New(cfg.Gateway.MaxInflightSends, uint64(maxBacklog))
	gate.Sample(0, false)
	go gate.Monitor(pressureCtx, js)
	// ── WebSocket handler ─────────────────────────────────────────────────────
	membersClient := handler.NewChatMembershipClient(cfg.Gateway.ChatServiceURL, cfg.Service.InternalAuthToken, log)
	presenceClient := handler.NewPresenceClient(cfg.Gateway.PresenceServiceURL, cfg.Service.InternalAuthToken, log)
	wsHandler := handler.NewWSHandler(hub, authSvc, pub, membersClient, presenceClient, log, handler.WSHandlerOptions{
		AllowedOrigins: cfg.Gateway.AllowedOrigins,
		Gate:           gate,
		Identities:     handler.ScyllaIdentityStore{DB: scylla},
	})

	// ── Rate limiter ──────────────────────────────────────────────────────────
	rateLimiter := middleware.NewRateLimiter(cfg.Gateway.RateLimitRPS, cfg.Gateway.RateLimitBurst, cfg.Gateway.TrustedProxies)

	// ── HTTP routes ───────────────────────────────────────────────────────────
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", wsHandler.ServeWS)
	mux.HandleFunc("GET /testui", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		_, _ = w.Write(testuiHTML)
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		natsOk := nc != nil && nc.IsConnected()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":      "ok",
			"service":     "gateway",
			"connections": hub.ConnectionCount(),
			"nats":        natsOk,
			"gateway_id":  gatewayID,
		})
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if hub.ConnectionCount() >= int64(cfg.Gateway.MaxConnections) {
			http.Error(w, "at capacity", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusOK)
	})

	handler.RegisterSessionRoutes(mux, authSvc)

	// ── Auth routes (register / login) ───────────────────────────────────────
	if scylla != nil {
		authH := handler.NewAuthHandler(scylla, authSvc, cfg.Auth.BCryptCost, log).WithProtection(middleware.RedisAuthLimiter{Client: rdb, IPLimit: cfg.Auth.IPLimit, AccountLimit: cfg.Auth.AccountLimit, Window: cfg.Auth.RateWindow}, cfg.Auth.BcryptConcurrency, rateLimiter.ClientKey)
		mux.HandleFunc("POST /api/v1/auth/register", authH.Register)
		mux.HandleFunc("POST /api/v1/auth/login", authH.Login)
	}

	// ── Media upload / serve ─────────────────────────────────────────────────
	mediaCfg := handler.MediaConfig{
		Endpoint:  cfg.MinIO.Endpoint,
		AccessKey: cfg.MinIO.AccessKey,
		SecretKey: cfg.MinIO.SecretKey,
		Bucket:    cfg.MinIO.Bucket,
		UseSSL:    cfg.MinIO.UseSSL,
	}
	mediaH, err := handler.NewMediaHandler(mediaCfg, membersClient, log)
	if err != nil {
		log.Error().Err(err).Msg("media handler unavailable — uploads disabled")
	} else {
		mux.Handle("POST /api/v1/upload", authSvc.Middleware(http.HandlerFunc(mediaH.ServeUpload)))
		mux.Handle("GET /api/v1/media/{id}/{name}", authSvc.Middleware(http.HandlerFunc(mediaH.ServeMedia)))
	}

	// Public room APIs retain the user's Authorization header for chat-service.
	chatTarget, _ := url.Parse(cfg.Gateway.ChatServiceURL)
	chatProxy := &httputil.ReverseProxy{Transport: tracing.Transport{}, Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(chatTarget)
		r.Out.Header.Del("X-Internal-Token")
	}}
	mux.Handle("/api/v1/rooms", authSvc.Middleware(http.StripPrefix("/api/v1", chatProxy)))
	mux.Handle("/api/v1/rooms/", authSvc.Middleware(http.StripPrefix("/api/v1", chatProxy)))

	// ── Dev proxy: forward /proxy/{svc}/* to backend services (avoids CORS) ──
	if cfg.IsDevelopment() {
		internalToken := cfg.Service.InternalAuthToken
		for prefix, rawURL := range map[string]string{
			"/proxy/chat/":     cfg.Gateway.ChatServiceURL,
			"/proxy/presence/": cfg.Gateway.PresenceServiceURL,
			"/proxy/push/":     cfg.Gateway.PushServiceURL,
		} {
			target, _ := url.Parse(rawURL)
			proxy := &httputil.ReverseProxy{
				Rewrite: func(r *httputil.ProxyRequest) {
					r.SetURL(target)
					r.Out.Host = target.Host
					if internalToken != "" {
						r.Out.Header.Set("X-Internal-Token", internalToken)
					}
				},
			}
			strip := prefix[:len(prefix)-1]
			mux.Handle(prefix, http.StripPrefix(strip, proxy))
		}
	}

	// Dev-only: mint a JWT for any user with no authentication. Registered ONLY
	// in a development environment (IsDevelopment); any non-dev or unrecognized
	// ENVIRONMENT leaves this route absent so it cannot be used for takeover.
	if cfg.IsDevelopment() {
		mux.HandleFunc("GET /api/v1/token", func(w http.ResponseWriter, r *http.Request) {
			userID := r.URL.Query().Get("user_id")
			username := r.URL.Query().Get("username")
			if userID == "" {
				http.Error(w, `{"error":"user_id required"}`, http.StatusBadRequest)
				return
			}
			if username == "" {
				username = userID
			}
			pair, err := authSvc.GenerateTokenPair(userID, username)
			if err != nil {
				http.Error(w, `{"error":"token generation failed"}`, http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(pair)
		})
	}

	// ── Metrics server (separate port) ────────────────────────────────────────
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", metrics.Handler())
	metricsServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Service.MetricsPort),
		Handler: metricsMux,
	}
	go func() {
		log.Info().Int("port", cfg.Service.MetricsPort).Msg("metrics server started")
		if err := metricsServer.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("metrics server failed")
		}
	}()

	// ── NATS delivery subscription ────────────────────────────────────────────
	var deliverySub, roomSub *nats.Subscription
	if nc != nil {
		sub := gwnat.NewSubscriber(nc, hub, log)

		deliverySub, err = sub.Subscribe(gatewayID)
		if err != nil {
			log.Error().Err(err).Str("gateway_id", gatewayID).Msg("failed to subscribe to push deliveries")
		}

		roomSub, err = sub.SubscribeRoomBroadcast()
		if err != nil {
			log.Error().Err(err).Msg("failed to subscribe to room broadcasts")
		}
	}

	// ── Main HTTP server ──────────────────────────────────────────────────────
	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Service.HTTPPort),
		Handler:           tracing.HTTP(rateLimiter.Middleware(mux)),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 16,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Info().Int("port", cfg.Service.HTTPPort).Msg("gateway started")
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("gateway server failed")
		}
	}()

	<-stop
	log.Info().Msg("shutting down gateway...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Stop accepting new connections and drain existing ones.
	_ = server.Shutdown(ctx)
	// Cancel authorization requests and presence loops before tearing down NATS.
	wsHandler.Shutdown(ctx)
	_ = metricsServer.Shutdown(ctx)

	// Clean up NATS subscriptions and drain connection.
	if deliverySub != nil {
		_ = deliverySub.Unsubscribe()
	}
	if roomSub != nil {
		_ = roomSub.Unsubscribe()
	}
	if nc != nil {
		_ = nc.Drain()
	}

	log.Info().Msg("gateway stopped")
}
