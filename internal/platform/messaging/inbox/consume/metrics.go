package inbox

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

var metrics = otelmetric.Bind("example.com/backend/internal/platform/messaging/inbox/consume", func(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter("inbox_operations_total")
})

func observeDelivery(ctx context.Context, phase, outcome string) {
	m, _ := metrics()
	m.Add(ctx, 1, metric.WithAttributes(attribute.String("inbox.phase", phase), attribute.String("inbox.outcome", outcome)))
}
