package otelviews_test

import (
	"slices"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestTransportDurationsShareBucketsAndDiscardRequestIDs(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	meter := otel.Meter("transport")
	names := []string{"http.server.request.duration", "rpc.server.call.duration", "rpc.client.call.duration"}
	for _, name := range names {
		duration, err := meter.Float64Histogram(name)
		if err != nil {
			t.Fatal(err)
		}
		duration.Record(t.Context(), 0.009, metric.WithAttributes(attribute.String("request.id", "first")))
		duration.Record(t.Context(), 0.012, metric.WithAttributes(attribute.String("request.id", "second")))
	}

	metrics := oteltest.CollectMetrics(t, reader)
	for _, name := range names {
		points := oteltest.HistogramPoints(t, metrics, name)
		if len(points) != 1 || points[0].Count != 2 || points[0].Attributes.Len() != 0 {
			t.Fatalf("%s: expected one aggregate without request IDs, got %+v", name, points)
		}
		point := points[0]
		if !slices.Equal(point.Bounds, []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}) ||
			point.BucketCounts[1] != 1 || point.BucketCounts[2] != 1 {
			t.Errorf("%s: unexpected duration buckets %v with counts %v", name, point.Bounds, point.BucketCounts)
		}
	}
}
