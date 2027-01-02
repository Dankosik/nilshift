package oteltrace_test

import (
	"errors"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/telemetry/oteltrace"
)

func TestConfigureTracePropagatesWithoutSamplingAndPreservesSDK(t *testing.T) {
	oteltest.IsolateGlobals(t)
	logs := oteltest.CaptureLogs(t)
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
	sc := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(t.Context(), propagation.MapCarrier{
		"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"tracestate":  "vendor=private",
	}))
	if !sc.IsRemote() || sc.TraceState().Len() != 0 {
		t.Fatalf("expected TraceparentOnly propagator, got %v", sc)
	}
	otel.Handle(errors.New("private-sdk-error"))
	if out := logs.String(); !strings.Contains(out, `"msg":"telemetry SDK reported an issue"`) || strings.Contains(out, "private-sdk-error") {
		t.Fatalf("unexpected SDK error log: %q", out)
	}

	recorder := oteltest.RecordSpans(t)
	oteltrace.Configure()
	_, span = otel.Tracer("service").Start(t.Context(), "recorded")
	span.End()
	if spans := recorder.Ended(); len(spans) != 1 || spans[0].Name() != "recorded" {
		t.Fatalf("expected the installed provider to record the span, got %v", spans)
	}
}
