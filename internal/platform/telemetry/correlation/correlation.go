// Package correlation provides Layer 1 W3C traceparent propagation, operation
// reference context attachment, async attempt spans, and correlated JSON slog
// logging.
//
// It imports only the OpenTelemetry API (never the SDK or OTLP exporters) so
// lightweight services and Layer 1 packages can correlate logs and spans
// without linking telemetry export machinery.
package correlation

import (
	"context"
	"slices"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	traceparentHeader = "traceparent"
	traceparentV0Len  = 55
	operationRefLen   = 16
)

type operationRefKey struct{}

// WithOperationRef attaches a 16-character lowercase hexadecimal operation
// reference (logged as "op_ref") to ctx. Invalid values are ignored and ctx is
// returned unchanged.
func WithOperationRef(ctx context.Context, ref string) context.Context {
	if len(ref) != operationRefLen || strings.Trim(ref, "0123456789abcdef") != "" {
		return ctx
	}
	return context.WithValue(ctx, operationRefKey{}, ref)
}

// OperationRef returns the operation reference stored in ctx by
// WithOperationRef, or "" if none is present.
func OperationRef(ctx context.Context) string {
	ref, _ := ctx.Value(operationRefKey{}).(string)
	return ref
}

// TraceparentOnly is a propagation.TextMapPropagator that injects and extracts
// only the W3C "traceparent" header, ignoring tracestate and baggage.
type TraceparentOnly struct{}

// Inject writes the active valid span context from ctx to carrier's
// "traceparent" header.
func (TraceparentOnly) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if parent := Traceparent(ctx); parent != "" {
		carrier.Set(traceparentHeader, parent)
	}
}

// Extract reads only the "traceparent" header from carrier and attaches any
// valid remote span context to ctx.
func (TraceparentOnly) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	parent := traceparentCarrier{parent: carrier.Get(traceparentHeader)}
	return propagation.TraceContext{}.Extract(ctx, &parent)
}

// Fields returns the sole propagated header name ("traceparent").
func (TraceparentOnly) Fields() []string {
	return []string{traceparentHeader}
}

type traceparentCarrier struct {
	parent string
}

func (c *traceparentCarrier) Get(key string) string {
	if key == traceparentHeader {
		return c.parent
	}
	return ""
}

func (c *traceparentCarrier) Set(key, value string) {
	if key == traceparentHeader {
		c.parent = value
	}
}

func (c *traceparentCarrier) Keys() []string {
	if c.parent == "" {
		return nil
	}
	return []string{traceparentHeader}
}

// Traceparent formats the active valid span context in ctx as a W3C
// traceparent header value, or returns "" if ctx has no valid span context.
func Traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	var carrier traceparentCarrier
	propagation.TraceContext{}.Inject(ctx, &carrier)
	return carrier.parent
}

// ParseTraceparent strictly parses a 55-byte W3C traceparent version 00 string
// into a trace.SpanContext. Malformed inputs return an invalid SpanContext.
func ParseTraceparent(s string) trace.SpanContext {
	if len(s) != traceparentV0Len || !strings.HasPrefix(s, "00-") {
		return trace.SpanContext{}
	}
	return trace.SpanContextFromContext(
		(propagation.TraceContext{}).Extract(context.Background(), &traceparentCarrier{parent: s}),
	)
}

// Attempt describes a traced background or asynchronous execution attempt
// started by StartAttempt.
type Attempt struct {
	// Scope is the OpenTelemetry instrumentation scope passed to otel.Tracer.
	Scope string
	// Name is the span name.
	Name string
	// Parent is an optional W3C traceparent string from the originating request.
	Parent string
	// LinkParent starts a new root trace linked to Parent instead of parenting
	// the span directly under Parent.
	LinkParent bool
}

// StartAttempt starts a span for a using otel.Tracer(a.Scope). When a.Parent is
// empty or invalid it starts a new root trace; when a.LinkParent is true it
// starts a new root trace with a span link to a.Parent; otherwise it parents
// the span under the remote span context. Callers must call End on the returned
// span.
func StartAttempt(ctx context.Context, a Attempt, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	var extra []trace.SpanStartOption
	remote := ParseTraceparent(a.Parent)
	switch {
	case !remote.IsValid():
		extra = []trace.SpanStartOption{trace.WithNewRoot()}
	case a.LinkParent:
		extra = []trace.SpanStartOption{trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote})}
	default:
		ctx = trace.ContextWithRemoteSpanContext(ctx, remote)
	}
	return otel.Tracer(a.Scope).Start(ctx, a.Name, slices.Concat(extra, opts)...) //nolint:spancheck // caller ends returned span
}
