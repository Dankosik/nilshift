// Package oteltrace provides Layer 1 baseline OpenTelemetry trace provider,
// propagator, and error-handler configuration without linking OTLP exporters.
package oteltrace

import (
	"log/slog"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"example.com/backend/internal/platform/telemetry/correlation"
)

// Configure installs a NeverSample *sdktrace.TracerProvider if the current
// global tracer provider is not already an *sdktrace.TracerProvider, sets
// correlation.TraceparentOnly as the global TextMapPropagator, and installs a
// redacted slog.Warn OpenTelemetry error handler.
func Configure() {
	if _, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); !ok {
		otel.SetTracerProvider(sdktrace.NewTracerProvider(
			sdktrace.WithoutPanicRecording(),
			sdktrace.WithSampler(sdktrace.NeverSample()),
		))
	}
	otel.SetTextMapPropagator(correlation.TraceparentOnly{})
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		slog.Warn("telemetry SDK reported an issue")
	}))
}
