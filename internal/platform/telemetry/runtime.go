package telemetry

import (
	"context"
	"fmt"
	"math"
	"runtime/metrics"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/semconv/v1.45.0/goconv"

	"example.com/backend/internal/platform/internal/runtimemetrics"
	"example.com/backend/internal/platform/service/configerr"
)

const runtimeScopeName = "example.com/backend/internal/platform/telemetry/runtime"

var runtimeGauges = [...]struct {
	source, name, description string
}{
	{
		source:      "/gc/heap/live:bytes",
		name:        "go_memory_heap_live_bytes",
		description: "Heap memory occupied by live objects marked by the previous GC cycle.",
	},
	{
		source:      "/gc/limiter/last-enabled:gc-cycle",
		name:        "go_gc_limiter_last_enabled_cycle",
		description: "GC cycle when the Go GC CPU limiter was last enabled (0 if never enabled).",
	},
	{
		source:      "/sched/threads/total:threads",
		name:        "go_threads",
		description: "Current count of live OS threads owned by the Go runtime.",
	},
	{
		source:      "/sched/goroutines/runnable:goroutines",
		name:        "go_goroutines_runnable",
		description: "Count of runnable goroutines waiting for CPU execution.",
	},
}

// ObserveRuntime registers OpenTelemetry observable gauges and counters on
// provider for Go runtime memory, GC, CPU, goroutine, thread, and configuration
// metrics. Returns configerr.ErrAssembly if provider is nil. Callers should
// invoke the returned unregister function during shutdown.
func ObserveRuntime(provider metric.MeterProvider) (unregister func(), err error) {
	if provider == nil {
		return nil, fmt.Errorf("%w: missing meter provider", configerr.ErrAssembly)
	}
	meter := provider.Meter(runtimeScopeName, metric.WithSchemaURL(semconv.SchemaURL))

	memoryUsed, err := goconv.NewMemoryUsed(meter)
	if err != nil {
		return nil, err
	}
	memoryLimit, err := goconv.NewMemoryLimit(meter)
	if err != nil {
		return nil, err
	}
	memoryGCGoal, err := goconv.NewMemoryGCGoal(meter)
	if err != nil {
		return nil, err
	}
	memoryAllocated, err := goconv.NewMemoryAllocated(meter)
	if err != nil {
		return nil, err
	}
	gcCycles, err := goconv.NewMemoryGCCyclesObservable(meter)
	if err != nil {
		return nil, err
	}
	cpuTime, err := goconv.NewCPUTimeObservable(meter)
	if err != nil {
		return nil, err
	}
	goroutineCount, err := goconv.NewGoroutineCount(meter)
	if err != nil {
		return nil, err
	}
	processorLimit, err := goconv.NewProcessorLimit(meter)
	if err != nil {
		return nil, err
	}
	configGOGC, err := goconv.NewConfigGogc(meter)
	if err != nil {
		return nil, err
	}

	samples := make([]metrics.Sample, 0, 18)
	addSample := func(name string) int {
		samples = append(samples, metrics.Sample{Name: name})
		return len(samples) - 1
	}
	idxMemTotal := addSample("/memory/classes/total:bytes")
	idxMemHeapReleased := addSample("/memory/classes/heap/released:bytes")
	idxMemHeapStacks := addSample("/memory/classes/heap/stacks:bytes")
	idxMemLimit := addSample(runtimemetrics.MetricGOMEMLIMIT)
	idxProcessorLimit := addSample(runtimemetrics.MetricGOMAXPROCS)
	idxConfigGOGC := addSample(runtimemetrics.MetricGOGC)

	memStackOpt := metric.WithAttributes(memoryUsed.AttrMemoryType(goconv.MemoryTypeStack))
	memOtherOpt := metric.WithAttributes(memoryUsed.AttrMemoryType(goconv.MemoryTypeOther))
	cpuStates := [...]struct {
		sample int
		state  metric.ObserveOption
	}{
		{addSample("/cpu/classes/user:cpu-seconds"), metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateUser))},
		{addSample("/cpu/classes/gc/total:cpu-seconds"), metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateGC))},
		{addSample("/cpu/classes/scavenge/total:cpu-seconds"), metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateScavenge))},
		{addSample("/cpu/classes/idle:cpu-seconds"), metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateIdle))},
	}

	type reading struct {
		sample     int
		instrument metric.Int64Observable
	}
	readings := []reading{
		{addSample("/gc/heap/goal:bytes"), memoryGCGoal.Inst()},
		{addSample("/gc/heap/allocs:bytes"), memoryAllocated.Inst()},
		{addSample("/gc/cycles/total:gc-cycles"), gcCycles.Inst()},
		{addSample("/sched/goroutines:goroutines"), goroutineCount.Inst()},
	}
	for _, g := range runtimeGauges {
		gauge, err := meter.Int64ObservableGauge(g.name, metric.WithDescription(g.description))
		if err != nil {
			return nil, err
		}
		readings = append(readings, reading{addSample(g.source), gauge})
	}

	instruments := []metric.Observable{
		memoryUsed.Inst(), memoryLimit.Inst(), cpuTime.Inst(), processorLimit.Inst(), configGOGC.Inst(),
	}
	for _, r := range readings {
		instruments = append(instruments, r.instrument)
	}
	var mu sync.Mutex
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		mu.Lock()
		defer mu.Unlock()
		metrics.Read(samples)

		total := readUint64(samples[idxMemTotal])
		released := readUint64(samples[idxMemHeapReleased])
		stacks := readUint64(samples[idxMemHeapStacks])
		used := total - min(total, released)
		other := used - min(used, stacks)
		o.ObserveInt64(memoryUsed.Inst(), clampInt64(stacks), memStackOpt)
		o.ObserveInt64(memoryUsed.Inst(), clampInt64(other), memOtherOpt)

		if limit, configured := runtimemetrics.ConfiguredMemoryLimit(samples[idxMemLimit].Value); configured {
			o.ObserveInt64(memoryLimit.Inst(), limit)
		}
		o.ObserveInt64(processorLimit.Inst(), runtimemetrics.ProcessorLimit(samples[idxProcessorLimit].Value))
		if percent, ok := runtimemetrics.GOGCPercent(samples[idxConfigGOGC].Value); ok {
			o.ObserveInt64(configGOGC.Inst(), percent)
		}

		for _, cpu := range cpuStates {
			o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[cpu.sample]), cpu.state)
		}
		for _, r := range readings {
			o.ObserveInt64(r.instrument, clampInt64(readUint64(samples[r.sample])))
		}
		return nil
	}, instruments...)
	if err != nil {
		return nil, err
	}
	return func() { _ = reg.Unregister() }, nil
}

const metricScheduleLatencies = "/sched/latencies:seconds"

var scheduleLatencyTargets = []float64{
	0.0001,
	0.00025,
	0.0005,
	0.001,
	0.0025,
	0.005,
	0.01,
	0.025,
	0.05,
	0.1,
	0.25,
	1.0,
}

type schedulerLatencyProducer struct {
	mu        sync.Mutex
	startTime time.Time
	samples   []metrics.Sample
}

// NewSchedulerLatencyProducer returns a concurrency-safe OpenTelemetry metric
// SDK Producer that reads /sched/latencies:seconds from runtime/metrics and
// rebins it into a cumulative go.schedule.duration histogram (0.1 ms to 1 s).
func NewSchedulerLatencyProducer() sdkmetric.Producer {
	return &schedulerLatencyProducer{
		startTime: time.Now(),
		samples:   []metrics.Sample{{Name: metricScheduleLatencies}},
	}
}

func (p *schedulerLatencyProducer) Produce(context.Context) ([]metricdata.ScopeMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	metrics.Read(p.samples)
	v := p.samples[0].Value
	if v.Kind() != metrics.KindFloat64Histogram {
		return nil, nil
	}
	dp, ok := rebinRuntimeHistogram(v.Float64Histogram(), scheduleLatencyTargets, p.startTime, time.Now())
	if !ok {
		return nil, nil
	}
	return []metricdata.ScopeMetrics{
		{
			Scope: instrumentation.Scope{
				Name:      runtimeScopeName,
				SchemaURL: semconv.SchemaURL,
			},
			Metrics: []metricdata.Metrics{
				{
					Name:        goconv.ScheduleDuration{}.Name(),
					Description: goconv.ScheduleDuration{}.Description(),
					Unit:        goconv.ScheduleDuration{}.Unit(),
					Data: metricdata.Histogram[float64]{
						Temporality: metricdata.CumulativeTemporality,
						DataPoints:  []metricdata.HistogramDataPoint[float64]{dp},
					},
				},
			},
		},
	}, nil
}

func rebinRuntimeHistogram(h *metrics.Float64Histogram, targets []float64, start, ts time.Time) (metricdata.HistogramDataPoint[float64], bool) {
	if h == nil || len(h.Counts) == 0 || len(h.Buckets) != len(h.Counts)+1 {
		return metricdata.HistogramDataPoint[float64]{}, false
	}
	bounds := snapUpperBounds(h.Buckets[1:], targets)
	if len(bounds) == 0 {
		return metricdata.HistogramDataPoint[float64]{}, false
	}
	counts := make([]uint64, len(bounds)+1)
	var total uint64
	var lowerBoundSum float64
	dst := 0
	for i, c := range h.Counts {
		upper := h.Buckets[i+1]
		for dst < len(bounds) && upper > bounds[dst] {
			dst++
		}
		counts[dst] += c
		total += c
		bucketLower := h.Buckets[i]
		if c > 0 && bucketLower > 0 && !math.IsInf(bucketLower, 0) {
			lowerBoundSum += bucketLower * float64(c)
		}
	}
	return metricdata.HistogramDataPoint[float64]{
		StartTime:    start,
		Time:         ts,
		Count:        total,
		Sum:          lowerBoundSum,
		Bounds:       bounds,
		BucketCounts: counts,
		Attributes:   attribute.NewSet(),
	}, true
}

func snapUpperBounds(nativeUpper, targets []float64) []float64 {
	bounds := make([]float64, 0, len(targets))
	pos := 0
	for _, target := range targets {
		for pos < len(nativeUpper) && (math.IsInf(nativeUpper[pos], -1) || nativeUpper[pos] < target) {
			pos++
		}
		if pos >= len(nativeUpper) || math.IsInf(nativeUpper[pos], 1) {
			break
		}
		b := nativeUpper[pos]
		if len(bounds) == 0 || b > bounds[len(bounds)-1] {
			bounds = append(bounds, b)
		}
	}
	return bounds
}

func readUint64(s metrics.Sample) uint64 {
	if s.Value.Kind() == metrics.KindUint64 {
		return s.Value.Uint64()
	}
	return 0
}

func readFloat64(s metrics.Sample) float64 {
	if s.Value.Kind() == metrics.KindFloat64 {
		return s.Value.Float64()
	}
	return 0
}

func clampInt64(v uint64) int64 {
	return int64(min(v, math.MaxInt64))
}
