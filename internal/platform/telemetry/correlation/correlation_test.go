package correlation_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/slogtest"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestTraceparentPropagatesOnlyTheParent(t *testing.T) {
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-03"
	var prop correlation.TraceparentOnly
	if !slices.Equal(prop.Fields(), []string{"traceparent"}) {
		t.Fatalf("Fields() = %v", prop.Fields())
	}
	ctx := prop.Extract(t.Context(), propagation.MapCarrier{
		"traceparent": parent,
		"tracestate":  "vendor=private",
	})
	if sc := trace.SpanContextFromContext(ctx); sc.TraceState().Len() != 0 || correlation.Traceparent(ctx) != parent {
		t.Fatalf("extracted span context = %+v, traceparent = %q", sc, correlation.Traceparent(ctx))
	}
	out := propagation.MapCarrier{}
	prop.Inject(ctx, out)
	if out["traceparent"] != parent || len(out) != 1 {
		t.Fatalf("injected carrier = %v", out)
	}
	empty := propagation.MapCarrier{}
	prop.Inject(t.Context(), empty)
	if len(empty) != 0 || correlation.Traceparent(t.Context()) != "" {
		t.Fatalf("unexpected injection without span: carrier=%v traceparent=%q", empty, correlation.Traceparent(t.Context()))
	}
}

func TestParseTraceparentMatchesOTelExtractor(t *testing.T) {
	const (
		traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		spanID  = "00f067aa01234567"
	)
	for _, tc := range []struct {
		raw   string
		flags trace.TraceFlags
	}{
		{"00-" + traceID + "-" + spanID + "-00", 0x00},
		{"00-" + traceID + "-" + spanID + "-01", trace.FlagsSampled},
		{"00-" + traceID + "-" + spanID + "-02", 0x02},
		{"00-" + traceID + "-" + spanID + "-03", 0x03},
	} {
		got := correlation.ParseTraceparent(tc.raw)
		if !got.IsValid() || !got.IsRemote() ||
			got.TraceID().String() != traceID ||
			got.SpanID().String() != spanID ||
			got.TraceFlags() != tc.flags {
			t.Errorf("ParseTraceparent(%q) = %+v", tc.raw, got)
		}
	}
	for _, raw := range []string{
		"00-" + traceID + "-" + spanID + "-04",
		"00-" + traceID + "-" + spanID + "-ff",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-" + spanID + "-01",
		"00-" + traceID + "-00F067AA01234567-01",
		"00-" + traceID + "-" + spanID + "-0A",
		"00-00000000000000000000000000000000-" + spanID + "-01",
		"00-" + traceID + "-0000000000000000-01",
		"01-" + traceID + "-" + spanID + "-01",
		"00_" + traceID + "-" + spanID + "-01",
		"00-" + traceID + "_" + spanID + "-01",
		"00-" + traceID + "-" + spanID + "_01",
		"00-" + traceID + "-" + spanID + "-01-extra",
		"",
		"invalid",
	} {
		if got := correlation.ParseTraceparent(raw); got.IsValid() {
			t.Errorf("ParseTraceparent(%q) unexpectedly accepted: %+v", raw, got)
		}
	}
}

func TestStartAttemptChildLinkAndNewRoot(t *testing.T) {
	rec := oteltest.RecordSpans(t)

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01"
	remote := correlation.ParseTraceparent(parent)

	activeCtx, active := otel.Tracer("local").Start(t.Context(), "caller")
	defer active.End()

	_, s1 := correlation.StartAttempt(activeCtx, correlation.Attempt{Scope: "test", Name: "first", Parent: parent}, trace.WithSpanKind(trace.SpanKindConsumer))
	s1.End()
	_, s2 := correlation.StartAttempt(activeCtx, correlation.Attempt{Scope: "test", Name: "retry", Parent: parent, LinkParent: true}, trace.WithSpanKind(trace.SpanKindConsumer))
	s2.End()
	_, s3 := correlation.StartAttempt(activeCtx, correlation.Attempt{Scope: "test", Name: "invalid", Parent: "bad"}, trace.WithSpanKind(trace.SpanKindConsumer))
	s3.End()

	ended := rec.Ended()
	if len(ended) != 3 {
		t.Fatalf("ended spans = %d, want 3", len(ended))
	}
	for i, sp := range ended {
		if sp.SpanKind() != trace.SpanKindConsumer {
			t.Fatalf("span[%d] kind = %v, want Consumer", i, sp.SpanKind())
		}
	}
	if ended[0].Parent().TraceID() != remote.TraceID() || ended[0].Parent().SpanID() != remote.SpanID() || len(ended[0].Links()) != 0 {
		t.Fatalf("first attempt parent=%+v links=%+v", ended[0].Parent(), ended[0].Links())
	}
	if ended[1].Parent().IsValid() || len(ended[1].Links()) != 1 || ended[1].Links()[0].SpanContext.TraceID() != remote.TraceID() || ended[1].Links()[0].SpanContext.SpanID() != remote.SpanID() {
		t.Fatalf("retry attempt parent=%+v links=%+v", ended[1].Parent(), ended[1].Links())
	}
	if ended[2].Parent().IsValid() || len(ended[2].Links()) != 0 {
		t.Fatalf("invalid parent span parent=%+v links=%+v", ended[2].Parent(), ended[2].Links())
	}
}

func TestWithOperationRefValidationAndLogging(t *testing.T) {
	const valid = "0123456789abcdef"
	const marker = "private-marker-1"
	var logs bytes.Buffer
	logger := correlation.NewLogger(&logs)
	ctx := correlation.WithOperationRef(t.Context(), valid)
	if got := correlation.OperationRef(ctx); got != valid {
		t.Fatalf("OperationRef = %q, want %q", got, valid)
	}
	logger.InfoContext(ctx, "operation step")
	if !strings.Contains(logs.String(), `"op_ref":"`+valid+`"`) {
		t.Fatalf("missing op_ref in log: %s", logs.String())
	}
	logs.Reset()
	for _, invalid := range []string{"", "0123456789abcde", "0123456789abcdef0", "0123456789ABCDEF", marker} {
		ctx := correlation.WithOperationRef(t.Context(), invalid)
		if got := correlation.OperationRef(ctx); got != "" {
			t.Fatalf("accepted invalid ref %q -> %q", invalid, got)
		}
		logger.InfoContext(ctx, "ignored step")
	}
	if strings.Contains(logs.String(), "op_ref") || strings.Contains(logs.String(), marker) {
		t.Fatalf("invalid op_ref leaked into logs: %s", logs.String())
	}
	logs.Reset()
	ctx = correlation.WithOperationRef(ctx, marker)
	logger.WithGroup("mail").InfoContext(ctx, "delivery", "attempt", 1)
	entries := parseJSONLines(t, logs.Bytes())
	if len(entries) != 1 || entries[0]["op_ref"] != valid || strings.Contains(logs.String(), marker) {
		t.Fatal("invalid operation reference replaced or leaked through the outer log field")
	}
}

func parseJSONLines(t *testing.T, raw []byte) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for line := range bytes.Lines(raw) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal(trimmed, &entry); err != nil {
			t.Fatalf("unmarshal log line %q: %v", trimmed, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

type redactedSecret struct {
	Raw string
}

func (redactedSecret) LogValue() slog.Value {
	return slog.StringValue("[redacted]")
}

type redactedPointerSecret struct {
	Raw string
}

func (*redactedPointerSecret) LogValue() slog.Value {
	return slog.StringValue("[redacted]")
}

func TestLoggerRedactsSecretsAndCorrelatesContext(t *testing.T) {
	correlation.NewLogger(nil).InfoContext(t.Context(), "discarded")

	const (
		wantTrace = "0123456789abcdef0123456789abcdef"
		wantSpan  = "0123456789abcdef"
		wantRef   = "fedcba9876543210"
		canary    = "struct-secret-canary"
	)
	sc := correlation.ParseTraceparent("00-" + wantTrace + "-" + wantSpan + "-01")
	ctx := correlation.WithOperationRef(trace.ContextWithSpanContext(t.Context(), sc), wantRef)

	var nilPtr *redactedPointerSecret
	var buf bytes.Buffer
	logger := correlation.NewLogger(&buf).WithGroup("http")
	logger.DebugContext(ctx, "ignored_debug", slog.String("invoice_id", "inv-debug"))
	logger.InfoContext(ctx, "invoice_created",
		slog.String("invoice_id", "inv-123"),
		slog.Any("val", redactedSecret{Raw: canary + "-val"}),
		slog.Any("ptr", &redactedPointerSecret{Raw: canary + "-ptr"}),
		slog.Any("nil_ptr", nilPtr),
	)

	out := buf.String()
	if strings.Contains(out, canary) || strings.Contains(out, "PANIC") {
		t.Fatalf("LogValuer leaked canary or panicked: %s", out)
	}
	entries := parseJSONLines(t, buf.Bytes())
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1: %s", len(entries), out)
	}
	entry := entries[0]
	if entry["level"] != "INFO" || entry["msg"] != "invoice_created" ||
		entry["trace_id"] != wantTrace || entry["span_id"] != wantSpan || entry["op_ref"] != wantRef {
		t.Fatalf("unexpected correlated entry: %v", entry)
	}
	group, ok := entry["http"].(map[string]any)
	if !ok || group["invoice_id"] != "inv-123" ||
		group["val"] != "[redacted]" || group["ptr"] != "[redacted]" || group["nil_ptr"] != "[redacted]" {
		t.Fatalf("unexpected http group: %v", entry)
	}
}

func TestHandlerPassesSlogtest(t *testing.T) {
	var buf bytes.Buffer
	if err := slogtest.TestHandler(correlation.NewLogger(&buf).Handler(), func() []map[string]any {
		return parseJSONLines(t, buf.Bytes())
	}); err != nil {
		t.Fatalf("slogtest.TestHandler failed: %v", err)
	}
}

func TestContextHandlerCorrelatesAcrossConcurrentGroups(t *testing.T) {
	const (
		wantTrace = "0123456789abcdef0123456789abcdef"
		wantSpan  = "0123456789abcdef"
		wantRef   = "fedcba9876543210"
	)
	sc := correlation.ParseTraceparent("00-" + wantTrace + "-" + wantSpan + "-01")
	ctx := correlation.WithOperationRef(trace.ContextWithSpanContext(t.Context(), sc), wantRef)

	var buf oteltest.LogBuffer
	base := correlation.NewLogger(&buf)
	withAttrs := base.With(slog.String("service", "orders"))
	grouped := withAttrs.WithGroup("http").With(slog.String("route", "/v1/orders"))
	nested := grouped.WithGroup("auth")

	var wg sync.WaitGroup
	wg.Go(func() { base.InfoContext(ctx, "root") })
	wg.Go(func() { withAttrs.InfoContext(ctx, "attrs") })
	wg.Go(func() { grouped.InfoContext(ctx, "grouped", slog.Int("status", 200)) })
	wg.Go(func() { nested.InfoContext(ctx, "nested", slog.String("scope", "orders:write")) })
	wg.Go(func() { grouped.InfoContext(context.Background(), "no_ctx") })
	wg.Wait()

	entries := parseJSONLines(t, buf.Bytes())
	if len(entries) != 5 {
		t.Fatalf("got %d entries, want 5", len(entries))
	}
	byMsg := make(map[string]map[string]any, len(entries))
	for _, entry := range entries {
		msg, _ := entry["msg"].(string)
		byMsg[msg] = entry
	}
	for _, msg := range []string{"root", "attrs", "grouped", "nested"} {
		e := byMsg[msg]
		if e["trace_id"] != wantTrace || e["span_id"] != wantSpan || e["op_ref"] != wantRef {
			t.Fatalf("%s correlation = %v", msg, e)
		}
	}
	if httpObj, ok := byMsg["grouped"]["http"].(map[string]any); !ok || byMsg["grouped"]["service"] != "orders" || httpObj["route"] != "/v1/orders" || httpObj["status"] != float64(200) {
		t.Fatalf("unexpected grouped entry: %v", byMsg["grouped"])
	}
	nestedHTTP, _ := byMsg["nested"]["http"].(map[string]any)
	if authObj, ok := nestedHTTP["auth"].(map[string]any); !ok || authObj["scope"] != "orders:write" {
		t.Fatalf("unexpected nested entry: %v", byMsg["nested"])
	}
	if _, hasTrace := byMsg["no_ctx"]["trace_id"]; hasTrace {
		t.Fatalf("no_ctx included trace_id: %v", byMsg["no_ctx"])
	}
	if _, hasRef := byMsg["no_ctx"]["op_ref"]; hasRef {
		t.Fatalf("no_ctx included op_ref: %v", byMsg["no_ctx"])
	}
}
