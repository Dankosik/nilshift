package service_test

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"math"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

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

func TestLoggerRedactsSecretsAndCorrelatesContext(t *testing.T) {
	service.NewLogger(nil).InfoContext(t.Context(), "discarded")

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
	logger := service.NewLogger(&buf).WithGroup("http")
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

func TestGOGCPercentDecoding(t *testing.T) {
	if got, ok := service.GOGCPercent(metrics.Value{}); ok || got != 0 {
		t.Fatalf("unavailable GOGC = (%d, %t), want (0, false)", got, ok)
	}
	prev := debug.SetGCPercent(0)
	t.Cleanup(func() { debug.SetGCPercent(prev) })
	samples := []metrics.Sample{{Name: service.MetricGOGC}}
	metrics.Read(samples)
	if got, ok := service.GOGCPercent(samples[0].Value); !ok || got != 0 {
		t.Fatalf("zero GOGC = (%d, %t), want (0, true)", got, ok)
	}
}

func TestLogRuntimeEnvelope(t *testing.T) {
	prevLimit := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prevLimit) })
	prevGOGC := debug.SetGCPercent(150)
	t.Cleanup(func() { debug.SetGCPercent(prevGOGC) })

	buf := oteltest.CaptureLogs(t)

	t.Run("unlimited_omits_gomemlimit_bytes_without_mutating", func(t *testing.T) {
		buf.Reset()
		debug.SetMemoryLimit(math.MaxInt64)
		debug.SetGCPercent(150)

		service.LogRuntime(t.Context(), "http")

		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 1 {
			t.Fatalf("got %d entries, want 1: %s", len(entries), buf.String())
		}
		e := entries[0]
		if e["msg"] != "process_runtime" || e["role"] != "http" ||
			e["go_version"] != runtime.Version() ||
			e["gomaxprocs"] != float64(runtime.GOMAXPROCS(0)) ||
			e["gogc"] != float64(150) ||
			e["gomemlimit_configured"] != false {
			t.Fatalf("unexpected unlimited runtime log: %v", e)
		}
		if _, exists := e["gomemlimit_bytes"]; exists {
			t.Fatalf("gomemlimit_bytes must be omitted when unlimited: %v", e)
		}
		if got := debug.SetMemoryLimit(-1); got != math.MaxInt64 {
			t.Fatalf("LogRuntime mutated GOMEMLIMIT to %d", got)
		}
	})

	t.Run("configured_limit_and_gogc_off_reported_accurately", func(t *testing.T) {
		buf.Reset()
		const wantLimit int64 = 384 << 20
		debug.SetMemoryLimit(wantLimit)
		debug.SetGCPercent(-1)

		service.LogRuntime(t.Context(), "worker")

		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 1 {
			t.Fatalf("got %d entries, want 1: %s", len(entries), buf.String())
		}
		e := entries[0]
		if e["role"] != "worker" || e["gogc"] != float64(-1) ||
			e["gomemlimit_configured"] != true || e["gomemlimit_bytes"] != float64(wantLimit) {
			t.Fatalf("unexpected configured runtime log: %v", e)
		}
	})
}
