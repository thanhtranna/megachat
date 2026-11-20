package logger

import (
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"
)

// New creates a high-performance structured logger.
// In production, outputs JSON for log aggregation.
// In dev, outputs human-readable console format.
func New(serviceName, env, level string) zerolog.Logger {
	var writer io.Writer

	if env == "dev" {
		writer = zerolog.ConsoleWriter{
			Out:        os.Stdout,
			TimeFormat: time.RFC3339,
		}
	} else {
		writer = os.Stdout // JSON output for production
	}

	lvl, err := zerolog.ParseLevel(level)
	if err != nil {
		lvl = zerolog.InfoLevel
	}

	return zerolog.New(writer).
		Level(lvl).
		With().
		Timestamp().
		Str("service", serviceName).
		Str("env", env).
		Caller().
		Logger()
}
