package telemetry_test

import (
	"context"
	"errors"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"sync"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestObserveRuntimeRejectsNilProvider(t *testing.T) {
	stop, err := telemetry.ObserveRuntime(nil)
	if !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) || stop != nil {
		t.Fatalf("ObserveRuntime(nil) = (nonNil=%t, %v), want (false, ErrAssembly)", stop != nil, err)
	}
}

func TestObserveRuntimeAndProducerMetrics(t *testing.T) {
	prevLimit := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prevLimit) })
	prevGOGC := debug.SetGCPercent(150)
	t.Cleanup(func() { debug.SetGCPercent(prevGOGC) })

	reader := sdkmetric.NewManualReader(sdkmetric.WithProducer(telemetry.NewSchedulerLatencyProducer()))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := mp.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})

	stop, err := telemetry.ObserveRuntime(mp)
	if err != nil {
		t.Fatalf("ObserveRuntime() = %v", err)
	}
	t.Cleanup(stop)

	metrics := oteltest.CollectMetrics(t, reader)
	if _, ok := metrics["go.memory.limit"]; ok {
		t.Fatalf("expected go.memory.limit to be omitted when unlimited, got %+v", metrics["go.memory.limit"])
	}

	const testLimit int64 = 512 << 20
	debug.SetMemoryLimit(testLimit)
	metrics = oteltest.CollectMetrics(t, reader)

	required := []string{
		"go.memory.used",
		"go.memory.limit",
		"go.memory.gc.goal",
		"go.memory.allocated",
		"go.memory.gc.cycles",
		"go.cpu.time",
		"go.goroutine.count",
		"go.processor.limit",
		"go.config.gogc",
		"go.schedule.duration",
		"go_memory_heap_live_bytes",
		"go_gc_limiter_last_enabled_cycle",
		"go_threads",
		"go_goroutines_runnable",
	}
	for _, name := range required {
		if _, ok := metrics[name]; !ok {
			t.Fatalf("missing runtime metric %q", name)
		}
	}

	usedSum, ok := metrics["go.memory.used"].Data.(metricdata.Sum[int64])
	if !ok || usedSum.IsMonotonic {
		t.Fatalf("unexpected go.memory.used data type: %T", metrics["go.memory.used"].Data)
	}
	var seenMemTypes []string
	var totalUsed int64
	for _, dp := range usedSum.DataPoints {
		if v, exists := dp.Attributes.Value("go.memory.type"); exists {
			seenMemTypes = append(seenMemTypes, v.AsString())
		}
		totalUsed += dp.Value
	}
	slices.Sort(seenMemTypes)
	if !slices.Equal(seenMemTypes, []string{"other", "stack"}) || totalUsed <= 0 {
		t.Fatalf("go.memory.used types=%v total=%d, want [other stack] with positive total", seenMemTypes, totalUsed)
	}

	cpuSum, ok := metrics["go.cpu.time"].Data.(metricdata.Sum[float64])
	if !ok || !cpuSum.IsMonotonic {
		t.Fatalf("unexpected go.cpu.time data: %+v", metrics["go.cpu.time"].Data)
	}
	var seenCPUStates []string
	for _, dp := range cpuSum.DataPoints {
		if v, exists := dp.Attributes.Value("go.cpu.state"); exists {
			seenCPUStates = append(seenCPUStates, v.AsString())
		}
		if math.IsNaN(dp.Value) || math.IsInf(dp.Value, 0) || dp.Value < 0 {
			t.Fatalf("invalid go.cpu.time value: %v", dp.Value)
		}
	}
	slices.Sort(seenCPUStates)
	if !slices.Equal(seenCPUStates, []string{"gc", "idle", "scavenge", "user"}) {
		t.Fatalf("go.cpu.time states=%v, want [gc idle scavenge user]", seenCPUStates)
	}

	schedHist, ok := metrics["go.schedule.duration"].Data.(metricdata.Histogram[float64])
	if !ok || len(schedHist.DataPoints) != 1 {
		t.Fatalf("unexpected go.schedule.duration data: %+v", metrics["go.schedule.duration"].Data)
	}
	dp := schedHist.DataPoints[0]
	if len(dp.Bounds) == 0 || len(dp.Bounds) > 12 || len(dp.BucketCounts) != len(dp.Bounds)+1 {
		t.Fatalf("unbounded or malformed go.schedule.duration buckets: len(Bounds)=%d len(Counts)=%d", len(dp.Bounds), len(dp.BucketCounts))
	}
	if !slices.IsSorted(dp.Bounds) || dp.Bounds[0] <= 0 || math.IsInf(dp.Bounds[len(dp.Bounds)-1], 0) {
		t.Fatalf("invalid go.schedule.duration bounds: %v", dp.Bounds)
	}
	var bucketTotal uint64
	for _, c := range dp.BucketCounts {
		bucketTotal += c
	}
	if bucketTotal != dp.Count {
		t.Fatalf("go.schedule.duration count=%d != sum(BucketCounts)=%d", dp.Count, bucketTotal)
	}
	if math.IsNaN(dp.Sum) || math.IsInf(dp.Sum, 0) || dp.Sum < 0 {
		t.Fatalf("invalid go.schedule.duration sum: %v", dp.Sum)
	}
	if dp.StartTime.IsZero() || dp.Time.Before(dp.StartTime) {
		t.Fatalf("invalid go.schedule.duration timestamps: start=%v time=%v", dp.StartTime, dp.Time)
	}

	for _, tc := range []struct {
		name      string
		monotonic bool
		check     func(int64) bool
		want      string
	}{
		{"go.memory.limit", false, func(v int64) bool { return v == testLimit }, "testLimit"},
		{"go.processor.limit", false, func(v int64) bool { return v == int64(runtime.GOMAXPROCS(0)) }, "GOMAXPROCS"},
		{"go.config.gogc", false, func(v int64) bool { return v == 150 }, "150"},
		{"go.goroutine.count", false, func(v int64) bool { return v > 0 }, "> 0"},
		{"go.memory.gc.goal", false, func(v int64) bool { return v > 0 }, "> 0"},
		{"go.memory.allocated", true, func(v int64) bool { return v > 0 }, "> 0"},
		{"go.memory.gc.cycles", true, func(v int64) bool { return v >= 0 }, ">= 0"},
	} {
		sum, ok := metrics[tc.name].Data.(metricdata.Sum[int64])
		if !ok || sum.IsMonotonic != tc.monotonic || len(sum.DataPoints) != 1 || !tc.check(sum.DataPoints[0].Value) {
			t.Fatalf("%s = %+v, want monotonic=%t value %s", tc.name, metrics[tc.name].Data, tc.monotonic, tc.want)
		}
	}
	for _, tc := range []struct {
		name  string
		check func(int64) bool
		want  string
	}{
		{"go_threads", func(v int64) bool { return v > 0 }, "> 0"},
		{"go_gc_limiter_last_enabled_cycle", func(v int64) bool { return v >= 0 }, ">= 0"},
		{"go_goroutines_runnable", func(v int64) bool { return v >= 0 }, ">= 0"},
		{"go_memory_heap_live_bytes", func(v int64) bool { return v >= 0 && v <= totalUsed }, "in [0, totalUsed]"},
	} {
		gauge, ok := metrics[tc.name].Data.(metricdata.Gauge[int64])
		if !ok || len(gauge.DataPoints) != 1 || !tc.check(gauge.DataPoints[0].Value) {
			t.Fatalf("%s = %+v, want gauge value %s", tc.name, metrics[tc.name].Data, tc.want)
		}
	}

	debug.SetGCPercent(-1)
	offMetrics := oteltest.CollectMetrics(t, reader)
	offGOGC, ok := offMetrics["go.config.gogc"].Data.(metricdata.Sum[int64])
	if !ok || len(offGOGC.DataPoints) != 1 || offGOGC.DataPoints[0].Value != -1 {
		t.Fatalf("go.config.gogc(off) = %+v, want -1", offMetrics["go.config.gogc"].Data)
	}
	debug.SetGCPercent(prevGOGC)

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			var rm metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &rm); err != nil {
				t.Errorf("concurrent Collect() = %v", err)
			}
		})
	}
	wg.Wait()

	wg.Go(stop)
	wg.Go(stop)
	wg.Wait()
	afterStop := oteltest.CollectMetrics(t, reader)
	if _, ok := afterStop["go.goroutine.count"]; ok {
		t.Fatalf("expected observable runtime metrics to stop after unregister")
	}
	if _, ok := afterStop["go.schedule.duration"]; !ok {
		t.Fatal("unregister removed the reader's scheduler histogram")
	}
}
