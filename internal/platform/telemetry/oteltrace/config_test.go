package oteltrace_test

import (
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/telemetry/oteltrace"
)

func TestConfigurePropagatesOnlyTraceparent(t *testing.T) {
	oteltest.IsolateGlobals(t)
	oteltrace.Configure()
	p := otel.GetTextMapPropagator()
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	headers := propagation.MapCarrier{
		"traceparent": parent,
		"tracestate":  "vendor=private",
	}
	sc := trace.SpanContextFromContext(p.Extract(t.Context(), headers))
	if !sc.IsRemote() || sc.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || sc.TraceState().Len() != 0 {
		t.Errorf("unexpected remote span context: %v", sc)
	}

	local := propagation.TraceContext{}.Extract(t.Context(), headers)
	out := propagation.MapCarrier{}
	p.Inject(local, out)
	if len(out) != 1 || out["traceparent"] != parent {
		t.Errorf("propagated headers = %v, want only traceparent", out)
	}
	if fields := p.Fields(); !slices.Equal(fields, []string{"traceparent"}) {
		t.Errorf("propagator fields = %v, want only traceparent", fields)
	}
}

func TestConfigureTracePropagatesWithoutSamplingAndPreservesSDK(t *testing.T) {
	oteltest.IsolateGlobals(t)
	otel.SetTracerProvider(noop.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.Baggage{})
	oteltrace.Configure()

	ctx, span := otel.Tracer("service").Start(t.Context(), "local")
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	span.End()
	if !span.SpanContext().IsValid() || span.SpanContext().IsSampled() || !strings.HasSuffix(carrier["traceparent"], "-00") {
		t.Fatalf("expected unsampled trace propagation, got %v", carrier)
	}

	recorder := oteltest.RecordSpans(t)
	oteltrace.Configure()
	_, span = otel.Tracer("service").Start(t.Context(), "recorded")
	span.End()
	if spans := recorder.Ended(); len(spans) != 1 || spans[0].Name() != "recorded" {
		t.Fatalf("expected the installed provider to record the span, got %v", spans)
	}
}
