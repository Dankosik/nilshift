package display

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

type previewMetrics struct {
	events   metric.Int64Counter
	active   metric.Int64UpDownCounter
	commands metric.Float64Histogram
}

var displayMetrics = otelmetric.Bind("example.com/backend/examples/notes", func(meter metric.Meter) (previewMetrics, error) {
	events, eventErr := meter.Int64Counter("notes_display_events_total")
	active, activeErr := meter.Int64UpDownCounter("notes_display_active")
	commands, commandErr := meter.Float64Histogram("notes_cache_command_duration_seconds",
		metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1))
	return previewMetrics{events, active, commands}, errors.Join(eventErr, activeErr, commandErr)
})

type displayEvent string

const (
	participantWork               = "participant"
	routeRejected    displayEvent = "route_rejected"
	postgresRejected displayEvent = "postgres_rejected"
)

func reportDisplayRejection(ctx context.Context, cause displayEvent) {
	slog.WarnContext(ctx, "notes display overloaded", slog.String("cause", string(cause)))
	countDisplay(ctx, cause)
}

func countDisplay(ctx context.Context, event displayEvent) {
	if m, err := displayMetrics(); err == nil {
		m.events.Add(ctx, 1, metric.WithAttributes(attribute.String("display.event", string(event))))
	}
}

func activeDisplay(ctx context.Context, work string, delta int64) {
	if m, err := displayMetrics(); err == nil {
		m.active.Add(ctx, delta, metric.WithAttributes(attribute.String("display.work", work)))
	}
}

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
	case redis.IsPermissionError(err):
		return cacheSignal{outcome: cacheDenied, cause: "permission"}
	case redis.IsAuthError(err):
		return cacheSignal{outcome: cacheDenied, cause: "authentication"}
	}
	if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
		return cacheSignal{outcome: cacheTimeout, cause: "net_timeout"}
	}
	return cacheSignal{outcome: cacheError}
}

func recordCommand(ctx context.Context, command string, elapsed time.Duration, signal cacheSignal) {
	switch signal.outcome {
	case cacheInvalid, cacheError, cacheTimeout, cacheDenied:
		attrs := []slog.Attr{slog.String("command", command), slog.String("outcome", string(signal.outcome))}
		if signal.cause != "" {
			attrs = append(attrs, slog.String("cause", signal.cause))
		}
		slog.LogAttrs(ctx, slog.LevelWarn, "notes cache", attrs...)
	}
	if m, err := displayMetrics(); err == nil {
		m.commands.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
			attribute.String("cache.command", command), attribute.String("cache.outcome", string(signal.outcome))))
	}
}
