package otelconfig_test

import (
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace/noop"

	"example.com/backend/internal/platform/runtime/otelconfig"
	"example.com/backend/internal/platform/runtime/oteltest"
)

func TestConfigureTracePropagatesWithoutSamplingAndPreservesSDK(t *testing.T) {
	oteltest.IsolateGlobals(t)
	otel.SetTracerProvider(noop.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.Baggage{})
	otelconfig.ConfigureTrace()

	ctx, span := otel.Tracer("service").Start(t.Context(), "local")
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	span.End()
	if !span.SpanContext().IsValid() || span.SpanContext().IsSampled() || !strings.HasSuffix(carrier["traceparent"], "-00") {
		t.Fatalf("expected unsampled trace propagation, got %v", carrier)
	}

	recorder := oteltest.RecordSpans(t)
	otelconfig.ConfigureTrace()
	_, span = otel.Tracer("service").Start(t.Context(), "recorded")
	span.End()
	if spans := recorder.Ended(); len(spans) != 1 || spans[0].Name() != "recorded" {
		t.Fatalf("expected the installed provider to record the span, got %v", spans)
	}
}
