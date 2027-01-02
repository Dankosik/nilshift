package valkeyview

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

var commands = otelmetric.Bind("example.com/backend/internal/platform/cache/valkeyview", func(meter metric.Meter) (metric.Float64Histogram, error) {
	return meter.Float64Histogram("valkey_command_duration_seconds",
		metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1))
})

type (
	cacheCommand string
	cacheOutcome string
	cacheCause   string
)

const (
	cmdGet cacheCommand = "get"
	cmdSet cacheCommand = "set"

	outcomeOK       cacheOutcome = "ok"
	outcomeHit      cacheOutcome = "hit"
	outcomeMiss     cacheOutcome = "miss"
	outcomeCanceled cacheOutcome = "canceled"
	outcomeInvalid  cacheOutcome = "invalid"
	outcomeError    cacheOutcome = "error"
	outcomeTimeout  cacheOutcome = "timeout"
	outcomeDenied   cacheOutcome = "denied"

	causeDeadline       cacheCause = "deadline"
	causePoolTimeout    cacheCause = "pool_timeout"
	causeNetTimeout     cacheCause = "net_timeout"
	causeTrust          cacheCause = "trust"
	causePermission     cacheCause = "permission"
	causeAuthentication cacheCause = "authentication"
	causeServer         cacheCause = "server"
	causeCodec          cacheCause = "codec"
	causeDecode         cacheCause = "decode"
	causeValidation     cacheCause = "validation"
)

type cacheSignal struct {
	outcome cacheOutcome
	cause   cacheCause
}

func (s cacheSignal) isOutage() bool {
	return s.outcome == outcomeTimeout || (s.outcome == outcomeError && s.cause == "")
}

func (s cacheSignal) shouldWarn() bool {
	switch s.outcome {
	case outcomeInvalid, outcomeError, outcomeTimeout, outcomeDenied:
		return true
	default:
		return false
	}
}

func commandOutcome(err error) cacheSignal {
	switch {
	case err == nil:
		return cacheSignal{outcome: outcomeOK}
	case errors.Is(err, context.Canceled):
		return cacheSignal{outcome: outcomeCanceled}
	case errors.Is(err, context.DeadlineExceeded):
		return cacheSignal{outcome: outcomeTimeout, cause: causeDeadline}
	case errors.Is(err, goredis.ErrPoolTimeout):
		return cacheSignal{outcome: outcomeTimeout, cause: causePoolTimeout}
	case hasErrorType[*tls.CertificateVerificationError](err):
		return cacheSignal{outcome: outcomeError, cause: causeTrust}
	case goredis.IsPermissionError(err):
		return cacheSignal{outcome: outcomeDenied, cause: causePermission}
	case goredis.IsAuthError(err):
		return cacheSignal{outcome: outcomeDenied, cause: causeAuthentication}
	case hasErrorType[goredis.Error](err):
		return cacheSignal{outcome: outcomeError, cause: causeServer}
	case isNetTimeout(err):
		return cacheSignal{outcome: outcomeTimeout, cause: causeNetTimeout}
	default:
		return cacheSignal{outcome: outcomeError}
	}
}

func hasErrorType[T error](err error) bool {
	_, ok := errors.AsType[T](err)
	return ok
}

func isNetTimeout(err error) bool {
	netErr, ok := errors.AsType[net.Error](err)
	return ok && netErr.Timeout()
}

func (c *Client) recordCommand(ctx context.Context, command cacheCommand, elapsed time.Duration, signal cacheSignal) {
	if m, err := commands(); err == nil {
		m.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
			attribute.String("cache.command", string(command)),
			attribute.String("cache.outcome", string(signal.outcome)),
		))
	}
	if command == cmdGet {
		outage := signal.isOutage()
		wasOutage := c.lookupOutage.Swap(outage)
		if wasOutage && outage {
			return
		}
	}
	warn(ctx, command, signal)
}

func warn(ctx context.Context, command cacheCommand, signal cacheSignal) {
	if !signal.shouldWarn() {
		return
	}
	attrs := make([]slog.Attr, 0, 3)
	attrs = append(attrs,
		slog.String("command", string(command)),
		slog.String("outcome", string(signal.outcome)),
	)
	if signal.cause != "" {
		attrs = append(attrs, slog.String("cause", string(signal.cause)))
	}
	slog.LogAttrs(ctx, slog.LevelWarn, "valkey", attrs...)
}
