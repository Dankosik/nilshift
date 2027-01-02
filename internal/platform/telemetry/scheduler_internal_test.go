package telemetry

import (
	"math"
	"runtime/metrics"
	"slices"
	"testing"
	"time"
)

func TestRebinRuntimeHistogram(t *testing.T) {
	t.Parallel()
	h := &metrics.Float64Histogram{
		Buckets: []float64{math.Inf(-1), 0, 0.0005, 0.001, 0.002, 0.01, 0.05, 0.2, 2.0, math.Inf(1)},
		Counts:  []uint64{3, 5, 7, 11, 13, 17, 19, 23, 29},
	}
	targets := []float64{0.001, 0.01, 0.1}
	start := time.Unix(100, 0)
	ts := time.Unix(110, 0)

	dp, ok := rebinRuntimeHistogram(h, targets, start, ts)
	if !ok {
		t.Fatal("rebinRuntimeHistogram returned ok=false on valid histogram")
	}

	wantBounds := []float64{0.001, 0.01, 0.2}
	if !slices.Equal(dp.Bounds, wantBounds) {
		t.Fatalf("Bounds = %v, want %v", dp.Bounds, wantBounds)
	}
	wantCounts := []uint64{15, 24, 36, 52}
	if !slices.Equal(dp.BucketCounts, wantCounts) {
		t.Fatalf("BucketCounts = %v, want %v", dp.BucketCounts, wantCounts)
	}
	if dp.Count != 127 {
		t.Fatalf("Count = %d, want 127", dp.Count)
	}
	const wantSum = 63.7605
	if math.IsNaN(dp.Sum) || math.IsInf(dp.Sum, 0) || math.Abs(dp.Sum-wantSum) > 1e-9 {
		t.Fatalf("Sum = %v, want %v", dp.Sum, wantSum)
	}
	if !dp.StartTime.Equal(start) || !dp.Time.Equal(ts) {
		t.Fatalf("timestamps = (%v, %v), want (%v, %v)", dp.StartTime, dp.Time, start, ts)
	}
	h.Counts[0] = 999
	h.Buckets[2] = 999
	if dp.BucketCounts[0] != 15 || dp.Bounds[0] != 0.001 {
		t.Fatalf("rebinned datapoint aliased source histogram slices: bounds=%v counts=%v", dp.Bounds, dp.BucketCounts)
	}

	edge := &metrics.Float64Histogram{
		Buckets: []float64{math.Inf(-1), math.Inf(-1), 0, 0.05, 0.5, math.Inf(1)},
		Counts:  []uint64{0, 2, 0, 4, 0},
	}
	edgeDP, ok := rebinRuntimeHistogram(edge, []float64{0.01, 0.02, 0.5, 1.0}, start, ts)
	if !ok {
		t.Fatal("rebinRuntimeHistogram rejected edge histogram")
	}
	if !slices.Equal(edgeDP.Bounds, []float64{0.05, 0.5}) {
		t.Fatalf("edge Bounds = %v, want [0.05 0.5]", edgeDP.Bounds)
	}
	if !slices.Equal(edgeDP.BucketCounts, []uint64{2, 4, 0}) || edgeDP.Count != 6 {
		t.Fatalf("edge counts = %v total=%d, want [2 4 0] total=6", edgeDP.BucketCounts, edgeDP.Count)
	}
	if math.IsNaN(edgeDP.Sum) || math.IsInf(edgeDP.Sum, 0) || math.Abs(edgeDP.Sum-0.2) > 1e-9 {
		t.Fatalf("edge Sum = %v, want 0.2", edgeDP.Sum)
	}

	if _, ok := rebinRuntimeHistogram(nil, targets, start, ts); ok {
		t.Fatal("expected ok=false for nil histogram")
	}
	if _, ok := rebinRuntimeHistogram(&metrics.Float64Histogram{Buckets: []float64{0}}, targets, start, ts); ok {
		t.Fatal("expected ok=false for degenerate histogram")
	}
	if _, ok := rebinRuntimeHistogram(&metrics.Float64Histogram{
		Buckets: []float64{0, 1},
		Counts:  []uint64{1, 2},
	}, targets, start, ts); ok {
		t.Fatal("expected ok=false for mismatched bucket/count lengths")
	}
	if _, ok := rebinRuntimeHistogram(&metrics.Float64Histogram{
		Buckets: []float64{math.Inf(-1), math.Inf(1)},
		Counts:  []uint64{1},
	}, targets, start, ts); ok {
		t.Fatal("expected ok=false when no finite upper bounds exist")
	}
}
