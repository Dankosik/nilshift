package inbox

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

type deliveryMetrics struct {
	outcomes  metric.Int64Counter
	lastSweep metric.Int64Gauge
}

var metrics = otelmetric.Bind("example.com/backend/internal/platform/inbox/consume", func(m metric.Meter) (deliveryMetrics, error) {
	outcomes, err := m.Int64Counter("inbox_operations_total")
	last, errLast := m.Int64Gauge("inbox_last_sweep_timestamp_seconds")
	return deliveryMetrics{outcomes, last}, errors.Join(err, errLast)
})

func observeDelivery(ctx context.Context, phase, outcome string) {
	m, _ := metrics()
	m.outcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("inbox.phase", phase), attribute.String("inbox.outcome", outcome)))
}

func observeSweep(ctx context.Context) {
	m, _ := metrics()
	m.lastSweep.Record(ctx, time.Now().Unix())
}
