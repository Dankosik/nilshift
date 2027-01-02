package sharedread

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

var metrics = otelmetric.Bind("example.com/backend/internal/platform/cache/sharedread", func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("shared_read_events_total")
})

func count(ctx context.Context, name, event string) {
	if m, err := metrics(); err == nil {
		m.Add(ctx, 1, metric.WithAttributes(attribute.String("view.name", name), attribute.String("view.event", event)))
	}
}
