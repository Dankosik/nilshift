package notes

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
	routeRejected    displayEvent = "route_rejected"
	postgresRejected displayEvent = "postgres_rejected"
)

func countDisplay(ctx context.Context, event displayEvent) {
	if event == routeRejected || event == postgresRejected {
		slog.WarnContext(ctx, "notes display overloaded", slog.String("cause", string(event)))
	}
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

func commandOutcome(err error) cacheOutcome {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, redis.ErrPoolTimeout):
		return "timeout"
	case redis.IsPermissionError(err), redis.IsAuthError(err):
		return "denied"
	}
	if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
		return "timeout"
	}
	return "error"
}

func recordCommand(ctx context.Context, command string, elapsed time.Duration, outcome cacheOutcome) {
	switch outcome {
	case "invalid", "error", "timeout", "denied":
		slog.WarnContext(ctx, "notes cache", slog.String("command", command), slog.String("outcome", string(outcome)))
	}
	if m, err := displayMetrics(); err == nil {
		m.commands.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
			attribute.String("cache.command", command), attribute.String("cache.outcome", string(outcome))))
	}
}
