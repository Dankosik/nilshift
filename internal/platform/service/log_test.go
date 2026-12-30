package service_test

import (
	"bytes"
	"encoding/json/v2"
	"math"
	"runtime"
	"runtime/debug"
	"testing"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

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
