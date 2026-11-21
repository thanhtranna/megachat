package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// defaultJWTSecret is the built-in placeholder JWT signing secret. It is only
// permitted in a development environment; Validate rejects it everywhere else.
const defaultJWTSecret = "change-me-in-production"

// minSecretLen is the minimum accepted byte length for the JWT signing secret
// and the internal service-to-service shared token outside development.
const minSecretLen = 32

type Config struct {
	Service   ServiceConfig
	Gateway   GatewayConfig
	NATS      NATSConfig
	ScyllaDB  ScyllaDBConfig
	Redis     RedisConfig
	Auth      AuthConfig
	Telemetry TelemetryConfig
	MinIO     MinIOConfig
}

type ServiceConfig struct {
	Name              string
	Environment       string // dev, staging, production
	HTTPPort          int
	GRPCPort          int
	MetricsPort       int
	InternalAuthToken string
	// PushWorkers is only used by the push-service binary.
	PushWorkers int
	// ServerID is a stable identity for stateful pods (presence, gateway).
	ServerID string
}

type GatewayConfig struct {
	MaxInflightSends   int
	MaxBacklog         int
	MaxConnections     int
	WSReadBufferSize   int
	WSWriteBufferSize  int
	WSHandshakeTimeout time.Duration
	WSPingInterval     time.Duration
	WSPongTimeout      time.Duration
	MaxMessageSize     int64
	RateLimitRPS       int
	RateLimitBurst     int
	ChatServiceURL     string
	PresenceServiceURL string
	PushServiceURL     string
	AllowedOrigins     []string // empty = same-origin only; "*" = allow all (dev)
	TrustedProxies     []string // CIDRs allowed to set X-Forwarded-For
}

type MinIOConfig struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	UseSSL    bool
}

type NATSConfig struct {
	MaxStreamBytes int64
	URLs           string
	ClusterID      string
	MaxReconnects  int
	ReconnectWait  time.Duration
	MaxPending     int
	StreamReplicas int
	AckWait        time.Duration
	MaxDeliver     int
	FetchBatchSize int
}

type ScyllaDBConfig struct {
	Hosts           []string
	Keyspace        string
	Consistency     string
	NumConns        int
	MaxPreparedStmt int
	ConnectTimeout  time.Duration
	Timeout         time.Duration
	PageSize        int
	RetryPolicy     int // number of retries
}

type RedisConfig struct {
	Addrs        []string
	Password     string
	DB           int
	PoolSize     int
	MinIdleConns int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	MaxRetries   int
}

type AuthConfig struct {
	IPLimit           int
	AccountLimit      int
	BcryptConcurrency int
	RateWindow        time.Duration
	JWTSecret         string
	JWTExpiry         time.Duration
	RefreshExpiry     time.Duration
	BCryptCost        int
}

type TelemetryConfig struct {
	OTLPEndpoint    string
	SampleRate      float64
	MetricsInterval time.Duration
	LogLevel        string
}

// Load reads configuration from environment variables with sensible defaults
// designed for 500K RPS operation.
func Load() *Config {
	return &Config{
		Service: ServiceConfig{
			Name:              getEnv("SERVICE_NAME", "megachat"),
			Environment:       getEnv("ENVIRONMENT", "dev"),
			HTTPPort:          getEnvInt("HTTP_PORT", 8080),
			GRPCPort:          getEnvInt("GRPC_PORT", 9090),
			MetricsPort:       getEnvInt("METRICS_PORT", 9091),
			InternalAuthToken: getEnv("INTERNAL_AUTH_TOKEN", ""),
			PushWorkers:       getEnvInt("PUSH_WORKERS", 64),
			ServerID:          getEnv("SERVER_ID", defaultServerID()),
		},
		Gateway: GatewayConfig{
			MaxInflightSends:   getEnvInt("GW_MAX_INFLIGHT_SENDS", 256),
			MaxBacklog:         getEnvInt("GW_MAX_BACKLOG", 10000),
			MaxConnections:     getEnvInt("GW_MAX_CONNECTIONS", 100000),
			WSReadBufferSize:   getEnvInt("GW_WS_READ_BUFFER", 4096),
			WSWriteBufferSize:  getEnvInt("GW_WS_WRITE_BUFFER", 4096),
			WSHandshakeTimeout: getEnvDuration("GW_WS_HANDSHAKE_TIMEOUT", 5*time.Second),
			WSPingInterval:     getEnvDuration("GW_WS_PING_INTERVAL", 30*time.Second),
			WSPongTimeout:      getEnvDuration("GW_WS_PONG_TIMEOUT", 10*time.Second),
			MaxMessageSize:     int64(getEnvInt("GW_MAX_MSG_SIZE", 65536)), // 64KB
			RateLimitRPS:       getEnvInt("GW_RATE_LIMIT_RPS", 100),
			RateLimitBurst:     getEnvInt("GW_RATE_LIMIT_BURST", 200),
			ChatServiceURL:     getEnv("CHAT_SERVICE_URL", "http://localhost:8081"),
			PresenceServiceURL: getEnv("PRESENCE_SERVICE_URL", "http://localhost:8082"),
			PushServiceURL:     getEnv("PUSH_SERVICE_URL", "http://localhost:8083"),
			AllowedOrigins:     getEnvCSV("GW_ALLOWED_ORIGINS", nil),
			TrustedProxies:     getEnvCSV("GW_TRUSTED_PROXIES", nil),
		},
		MinIO: MinIOConfig{
			Endpoint:  getEnv("MINIO_ENDPOINT", "localhost:9000"),
			AccessKey: getEnv("MINIO_ACCESS_KEY", "megachat"),
			SecretKey: getEnv("MINIO_SECRET_KEY", "megachat123"),
			Bucket:    getEnv("MINIO_BUCKET", "megachat-media"),
			UseSSL:    getEnv("MINIO_USE_SSL", "false") == "true",
		},
		NATS: NATSConfig{
			MaxStreamBytes: int64(getEnvInt("NATS_MAX_STREAM_BYTES", 1073741824)),
			URLs:           getEnv("NATS_URLS", "nats://localhost:4222"),
			ClusterID:      getEnv("NATS_CLUSTER_ID", "megachat-cluster"),
			MaxReconnects:  getEnvInt("NATS_MAX_RECONNECTS", 60),
			ReconnectWait:  getEnvDuration("NATS_RECONNECT_WAIT", 2*time.Second),
			MaxPending:     getEnvInt("NATS_MAX_PENDING", 1048576), // 1M
			StreamReplicas: getEnvInt("NATS_STREAM_REPLICAS", 3),
			AckWait:        getEnvDuration("NATS_ACK_WAIT", 30*time.Second),
			MaxDeliver:     getEnvInt("NATS_MAX_DELIVER", 5),
			FetchBatchSize: getEnvInt("NATS_FETCH_BATCH", 256),
		},
		ScyllaDB: ScyllaDBConfig{
			Hosts:           splitEnv("SCYLLA_HOSTS", "localhost:9042"),
			Keyspace:        getEnv("SCYLLA_KEYSPACE", "megachat"),
			Consistency:     getEnv("SCYLLA_CONSISTENCY", "LOCAL_QUORUM"),
			NumConns:        getEnvInt("SCYLLA_NUM_CONNS", 4),
			MaxPreparedStmt: getEnvInt("SCYLLA_MAX_PREPARED", 1000),
			ConnectTimeout:  getEnvDuration("SCYLLA_CONNECT_TIMEOUT", 5*time.Second),
			Timeout:         getEnvDuration("SCYLLA_TIMEOUT", 3*time.Second),
			PageSize:        getEnvInt("SCYLLA_PAGE_SIZE", 100),
			RetryPolicy:     getEnvInt("SCYLLA_RETRIES", 3),
		},
		Redis: RedisConfig{
			Addrs:        splitEnv("REDIS_ADDRS", "localhost:6379"),
			Password:     getEnv("REDIS_PASSWORD", ""),
			DB:           getEnvInt("REDIS_DB", 0),
			PoolSize:     getEnvInt("REDIS_POOL_SIZE", 200),
			MinIdleConns: getEnvInt("REDIS_MIN_IDLE", 50),
			DialTimeout:  getEnvDuration("REDIS_DIAL_TIMEOUT", 3*time.Second),
			ReadTimeout:  getEnvDuration("REDIS_READ_TIMEOUT", 1*time.Second),
			WriteTimeout: getEnvDuration("REDIS_WRITE_TIMEOUT", 1*time.Second),
			MaxRetries:   getEnvInt("REDIS_MAX_RETRIES", 3),
		},
		Auth: AuthConfig{
			IPLimit:           getEnvInt("AUTH_IP_LIMIT", 60),
			AccountLimit:      getEnvInt("AUTH_ACCOUNT_LIMIT", 10),
			BcryptConcurrency: getEnvInt("AUTH_BCRYPT_CONCURRENCY", 8),
			RateWindow:        getEnvDuration("AUTH_RATE_WINDOW", time.Minute),
			JWTSecret:         getEnv("JWT_SECRET", defaultJWTSecret),
			JWTExpiry:         getEnvDuration("JWT_EXPIRY", 24*time.Hour),
			RefreshExpiry:     getEnvDuration("JWT_REFRESH_EXPIRY", 7*24*time.Hour),
			BCryptCost:        getEnvInt("BCRYPT_COST", 12),
		},
		Telemetry: TelemetryConfig{
			OTLPEndpoint:    os.Getenv("OTEL_ENDPOINT"),
			SampleRate:      getEnvFloat("OTEL_SAMPLE_RATE", 0.01), // 1% in prod
			MetricsInterval: getEnvDuration("METRICS_INTERVAL", 15*time.Second),
			LogLevel:        getEnv("LOG_LEVEL", "info"),
		},
	}
}

// IsDevelopment reports whether the service runs in a trusted local/dev
// environment where fail-open conveniences — the dev token endpoint, the dev
// service proxies, an empty internal-auth secret, and the placeholder JWT
// secret — are permitted. Only explicit development values qualify; any
// unknown, empty, or misspelled ENVIRONMENT is treated as production so the
// system fails closed rather than exposing dev-only surfaces by accident.
func (c *Config) IsDevelopment() bool {
	switch strings.ToLower(strings.TrimSpace(c.Service.Environment)) {
	case "dev", "development", "local", "test":
		return true
	default:
		return false
	}
}

// Validate enforces fail-closed security invariants before a service starts.
// In development it is a no-op. In any other environment it refuses to run with
// a missing, default, or too-short JWT secret or internal-auth token, so a
// misconfigured non-dev deploy fails to boot instead of running wide open.
func (c *Config) Validate() error {
	if c.IsDevelopment() {
		return nil
	}

	var problems []string

	switch s := c.Auth.JWTSecret; {
	case s == "":
		problems = append(problems, "JWT_SECRET must be set")
	case s == defaultJWTSecret:
		problems = append(problems, "JWT_SECRET must not be the built-in default value")
	case len(s) < minSecretLen:
		problems = append(problems, fmt.Sprintf("JWT_SECRET must be at least %d bytes (got %d)", minSecretLen, len(s)))
	}

	switch t := c.Service.InternalAuthToken; {
	case t == "":
		problems = append(problems, "INTERNAL_AUTH_TOKEN must be set")
	case len(t) < minSecretLen:
		problems = append(problems, fmt.Sprintf("INTERNAL_AUTH_TOKEN must be at least %d bytes (got %d)", minSecretLen, len(t)))
	}

	if len(problems) > 0 {
		return fmt.Errorf("insecure configuration for ENVIRONMENT=%q: %s (set ENVIRONMENT=dev for local development)",
			c.Service.Environment, strings.Join(problems, "; "))
	}
	return nil
}

func defaultServerID() string {
	if hostname, err := os.Hostname(); err == nil {
		return hostname
	}
	return "node-0"
}

func getEnvCSV(key string, fallback []string) []string {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parts := strings.Split(v, ",")
	out := parts[:0]
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}

	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}

	return fallback
}

func getEnvFloat(key string, fallback float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}

	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}

	return fallback
}

func splitEnv(key, fallback string) []string {
	v := getEnv(key, fallback)
	parts := []string{}
	current := ""
	for _, ch := range v {
		if ch == ',' {
			if current != "" {
				parts = append(parts, current)
			}
			current = ""
		} else {
			current += string(ch)
		}
	}

	if current != "" {
		parts = append(parts, current)
	}

	return parts
}
