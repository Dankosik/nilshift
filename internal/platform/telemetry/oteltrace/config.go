package oteltrace

import (
	"log/slog"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"example.com/backend/internal/platform/telemetry/correlation"
)

func Configure() {
	if _, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); !ok {
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample())))
	}
	otel.SetTextMapPropagator(correlation.TraceparentOnly{})
	redactTraceErrors()
}

func redactTraceErrors() {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		slog.Warn("telemetry SDK reported an issue")
	}))
}
