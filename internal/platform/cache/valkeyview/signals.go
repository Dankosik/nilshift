package valkeyview

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

var commands = otelmetric.Bind("example.com/backend/internal/platform/cache/valkeyview", func(meter metric.Meter) (metric.Float64Histogram, error) {
	return meter.Float64Histogram("valkey_command_duration_seconds",
		metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1))
})

type cacheOutcome string

const (
	cacheInvalid cacheOutcome = "invalid"
	cacheError   cacheOutcome = "error"
	cacheTimeout cacheOutcome = "timeout"
	cacheDenied  cacheOutcome = "denied"
)

type cacheSignal struct {
	outcome cacheOutcome
	cause   string
}

func commandOutcome(err error) cacheSignal {
	switch {
	case err == nil:
		return cacheSignal{outcome: "ok"}
	case errors.Is(err, context.Canceled):
		return cacheSignal{outcome: "canceled"}
	case errors.Is(err, context.DeadlineExceeded):
		return cacheSignal{outcome: cacheTimeout, cause: "deadline"}
	case errors.Is(err, redis.ErrPoolTimeout):
		return cacheSignal{outcome: cacheTimeout, cause: "pool_timeout"}
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return cacheSignal{outcome: cacheError, cause: "trust"}
	}
	if redis.IsPermissionError(err) {
		return cacheSignal{outcome: cacheDenied, cause: "permission"}
	}
	if redis.IsAuthError(err) {
		return cacheSignal{outcome: cacheDenied, cause: "authentication"}
	}
	if _, ok := errors.AsType[redis.Error](err); ok {
		return cacheSignal{outcome: cacheError, cause: "server"}
	}
	if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
		return cacheSignal{outcome: cacheTimeout, cause: "net_timeout"}
	}
	return cacheSignal{outcome: cacheError}
}

func (c *Client) recordCommand(ctx context.Context, command string, elapsed time.Duration, signal cacheSignal) {
	if m, err := commands(); err == nil {
		m.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
			attribute.String("cache.command", command), attribute.String("cache.outcome", string(signal.outcome))))
	}
	if command == "get" {
		outage := signal.outcome == cacheTimeout || (signal.outcome == cacheError && signal.cause == "")
		previous := c.lookupOutage.Swap(outage)
		if previous && outage {
			return
		}
	}
	warn(ctx, command, signal)
}

func warn(ctx context.Context, command string, signal cacheSignal) {
	switch signal.outcome {
	case cacheInvalid, cacheError, cacheTimeout, cacheDenied:
		attrs := []slog.Attr{slog.String("command", command), slog.String("outcome", string(signal.outcome))}
		if signal.cause != "" {
			attrs = append(attrs, slog.String("cause", signal.cause))
		}
		slog.LogAttrs(ctx, slog.LevelWarn, "valkey", attrs...)
	}
}
