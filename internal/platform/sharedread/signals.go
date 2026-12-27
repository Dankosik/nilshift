package sharedread

import (
	"context"
	"errors"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

type instruments struct {
	events metric.Int64Counter
	active metric.Int64UpDownCounter
}

var metrics = otelmetric.Bind("example.com/backend/internal/platform/sharedread", func(meter metric.Meter) (instruments, error) {
	events, eventErr := meter.Int64Counter("shared_read_events_total")
	active, activeErr := meter.Int64UpDownCounter("shared_read_active")
	return instruments{events, active}, errors.Join(eventErr, activeErr)
})

func reject(ctx context.Context, name, cause string) {
	slog.WarnContext(ctx, "shared read overloaded", slog.String("view", name), slog.String("cause", cause))
	count(ctx, name, cause)
}

func count(ctx context.Context, name, event string) {
	if m, err := metrics(); err == nil {
		m.events.Add(ctx, 1, metric.WithAttributes(attribute.String("view.name", name), attribute.String("view.event", event)))
	}
}

func active(ctx context.Context, name, work string, delta int64) {
	if m, err := metrics(); err == nil {
		m.active.Add(ctx, delta, metric.WithAttributes(attribute.String("view.name", name), attribute.String("view.work", work)))
	}
}
