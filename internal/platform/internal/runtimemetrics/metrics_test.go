package runtimemetrics_test

import (
	"runtime/debug"
	"runtime/metrics"
	"testing"

	"example.com/backend/internal/platform/internal/runtimemetrics"
)

func TestGOGCPercentDecoding(t *testing.T) {
	if got, ok := runtimemetrics.GOGCPercent(metrics.Value{}); ok || got != 0 {
		t.Fatalf("unavailable GOGC = (%d, %t), want (0, false)", got, ok)
	}
	prev := debug.SetGCPercent(0)
	t.Cleanup(func() { debug.SetGCPercent(prev) })
	samples := []metrics.Sample{{Name: runtimemetrics.MetricGOGC}}
	metrics.Read(samples)
	if got, ok := runtimemetrics.GOGCPercent(samples[0].Value); !ok || got != 0 {
		t.Fatalf("zero GOGC = (%d, %t), want (0, true)", got, ok)
	}
}
