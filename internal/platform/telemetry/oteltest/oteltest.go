// Package oteltest provides test-only helpers for isolating OpenTelemetry
// globals, capturing spans and metrics in memory, and recording correlated JSON
// logs.
//
// This package links testing and may only be imported by test suites and test
// support packages.
package oteltest

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/internal/platform/telemetry/otelviews"
)

const shutdownTimeout = 5 * time.Second

// IsolateGlobals snapshots the global OpenTelemetry tracer provider, meter
// provider, text map propagator, and error handler and restores them in
// t.Cleanup.
func IsolateGlobals(t testing.TB) {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevMP := otel.GetMeterProvider()
	prevProp := otel.GetTextMapPropagator()
	prevHandler := otel.GetErrorHandler()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		otel.SetTextMapPropagator(prevProp)
		otel.SetErrorHandler(prevHandler)
	})
}

// RecordSpans installs a TracerProvider backed by an in-memory SpanRecorder as
// the global tracer provider and restores and shuts it down in t.Cleanup.
func RecordSpans(t testing.TB, opts ...sdktrace.TracerProviderOption) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	allOpts := make([]sdktrace.TracerProviderOption, 0, len(opts)+1)
	allOpts = append(allOpts, opts...)
	allOpts = append(allOpts, sdktrace.WithSpanProcessor(recorder))
	provider := sdktrace.NewTracerProvider(allOpts...)
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), shutdownTimeout)
		defer cancel()
		if err := provider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return recorder
}

// RecordMetrics installs a MeterProvider with otelviews.Default() and a
// ManualReader as the global meter provider, restoring and shutting it down in
// t.Cleanup.
func RecordMetrics(t testing.TB, opts ...sdkmetric.ManualReaderOption) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader(opts...)
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithView(otelviews.Default()...),
		sdkmetric.WithReader(reader),
	)
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), shutdownTimeout)
		defer cancel()
		if err := provider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return reader
}

// CollectMetrics reads all recorded metrics from reader into a map keyed by
// metric name, failing t on collection errors or duplicate names across scopes.
func CollectMetrics(t testing.TB, reader *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]metricdata.Metrics)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if _, dup := byName[m.Name]; dup {
				t.Fatalf("duplicate metric %q across scopes", m.Name)
			}
			byName[m.Name] = m
		}
	}
	return byName
}

// IntSumPoints returns the int64 sum data points for metric name, failing t if
// the metric is missing or has a different aggregation type.
func IntSumPoints(t testing.TB, metrics map[string]metricdata.Metrics, name string) []metricdata.DataPoint[int64] {
	t.Helper()
	m, ok := metrics[name]
	if !ok {
		t.Fatalf("missing int64 sum metric %s", name)
	}
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("unexpected %s data type %T", name, m.Data)
	}
	return sum.DataPoints
}

// HistogramPoints returns the float64 histogram data points for metric name,
// failing t if the metric is missing or has a different aggregation type.
func HistogramPoints(t testing.TB, metrics map[string]metricdata.Metrics, name string) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	m, ok := metrics[name]
	if !ok {
		t.Fatalf("missing float64 histogram metric %s", name)
	}
	hist, ok := m.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("unexpected %s data type %T", name, m.Data)
	}
	return hist.DataPoints
}
