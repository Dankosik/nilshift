package sharedread

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

type viewEvent string

const (
	eventReader         viewEvent = "reader"
	eventCanceled       viewEvent = "canceled"
	eventViewRejected   viewEvent = "view_rejected"
	eventSource         viewEvent = "source"
	eventSourceRejected viewEvent = "source_rejected"
)

var metrics = otelmetric.Bind("example.com/backend/internal/platform/cache/sharedread", func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("shared_read_events_total")
})

func count(ctx context.Context, name string, event viewEvent) {
	if m, err := metrics(); err == nil {
		m.Add(ctx, 1, metric.WithAttributes(
			attribute.String("view.name", name),
			attribute.String("view.event", string(event)),
		))
	}
}
