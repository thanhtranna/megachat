// Package infra provides shared infrastructure initialisation helpers.
// Each function connects to a dependency, verifies liveness, and returns
// the ready client. Stream/schema setup is intentionally left to callers
// so services can configure their own subjects and retention policies.
package infra

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/gocql/gocql"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/config"
)

// InitRedis creates and pings a Redis universal client from config.
func InitRedis(cfg config.RedisConfig, log zerolog.Logger) (redis.UniversalClient, error) {
	log.Info().Strs("addrs", cfg.Addrs).Msg("connecting to redis")
	rdb := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:        cfg.Addrs,
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		MaxRetries:   cfg.MaxRetries,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	log.Info().Msg("redis connected")
	return rdb, nil
}

// InitNATS connects to NATS and returns both the bare connection and a
// JetStream context. Stream creation is the caller's responsibility so each
// service can declare exactly the subjects and retention policy it needs.
func InitNATS(cfg config.NATSConfig, log zerolog.Logger) (*nats.Conn, jetstream.JetStream, error) {
	log.Info().Str("urls", cfg.URLs).Msg("connecting to nats")
	nc, err := nats.Connect(cfg.URLs,
		nats.MaxReconnects(cfg.MaxReconnects),
		nats.ReconnectWait(cfg.ReconnectWait),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Error().Err(err).Msg("nats disconnected")
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			log.Info().Msg("nats reconnected")
		}),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("nats connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("jetstream init: %w", err)
	}

	log.Info().Msg("nats connected")
	return nc, js, nil
}

// InitNATSCore connects to NATS without initialising JetStream.
// Use this for services that only need core pub/sub (e.g. presence gossip).
func InitNATSCore(cfg config.NATSConfig, log zerolog.Logger) (*nats.Conn, error) {
	log.Info().Str("urls", cfg.URLs).Msg("connecting to nats")
	nc, err := nats.Connect(cfg.URLs,
		nats.MaxReconnects(cfg.MaxReconnects),
		nats.ReconnectWait(cfg.ReconnectWait),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Error().Err(err).Msg("nats disconnected")
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			log.Info().Msg("nats reconnected")
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("nats connect: %w", err)
	}

	log.Info().Msg("nats connected")
	return nc, nil
}

// InitScylla connects to ScyllaDB and returns a ready session.
// Schema migration is the caller's responsibility (run before calling this).
func InitScylla(cfg config.ScyllaDBConfig, log zerolog.Logger) (*gocql.Session, error) {
	hosts, port := ParseScyllaHosts(cfg.Hosts)
	log.Info().Strs("hosts", hosts).Int("port", port).Msg("connecting to scylladb")

	cluster := gocql.NewCluster(hosts...)
	cluster.Port = port
	cluster.Keyspace = cfg.Keyspace
	cluster.Consistency = ParseScyllaConsistency(cfg.Consistency)
	cluster.NumConns = cfg.NumConns
	cluster.Timeout = cfg.Timeout
	cluster.ConnectTimeout = cfg.ConnectTimeout
	cluster.RetryPolicy = &gocql.SimpleRetryPolicy{NumRetries: cfg.RetryPolicy}
	cluster.PageSize = cfg.PageSize

	session, err := cluster.CreateSession()
	if err != nil {
		return nil, fmt.Errorf("create session: %w", err)
	}

	log.Info().Msg("scylladb connected")
	return session, nil
}

// ParseScyllaHosts splits "host:port" strings into a deduplicated host list
// and the port to use (defaults to 9042 if no port is specified).
func ParseScyllaHosts(addrs []string) (hosts []string, port int) {
	port = 9042
	for _, addr := range addrs {
		if h, p, err := net.SplitHostPort(addr); err == nil {
			hosts = append(hosts, h)
			if pInt, err := strconv.Atoi(p); err == nil && pInt > 0 {
				port = pInt
			}
		} else {
			hosts = append(hosts, addr)
		}
	}

	return
}

// ParseScyllaConsistency maps a consistency name string to gocql.Consistency.
// Unrecognised values default to LocalQuorum.
func ParseScyllaConsistency(s string) gocql.Consistency {
	switch s {
	case "ONE":
		return gocql.One
	case "QUORUM":
		return gocql.Quorum
	case "ALL":
		return gocql.All
	default:
		return gocql.LocalQuorum
	}
}

// StreamReplicas returns 1 in dev/local environments, cfg.StreamReplicas otherwise.
func StreamReplicas(cfg config.NATSConfig, env string) int {
	if env == "dev" || env == "" {
		return 1
	}

	return cfg.StreamReplicas
}
