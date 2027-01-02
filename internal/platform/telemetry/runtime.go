package telemetry

import (
	"context"
	"fmt"
	"math"
	"runtime/metrics"
	"sync"

	"go.opentelemetry.io/otel/metric"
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
func ObserveRuntime(provider metric.MeterProvider) (func(), error) {
	if provider == nil {
		return nil, fmt.Errorf("%w: missing meter provider", configerr.ErrAssembly)
	}
	meter := provider.Meter(runtimeScopeName, metric.WithSchemaURL(semconv.SchemaURL))
	observer, err := newRuntimeObserver(meter)
	if err != nil {
		return nil, err
	}
	reg, err := meter.RegisterCallback(observer.observe, observer.observables...)
	if err != nil {
		return nil, err
	}
	return sync.OnceFunc(func() { _ = reg.Unregister() }), nil
}

type sampleIndex int

type sampleTable struct {
	samples []metrics.Sample
}

func (t *sampleTable) add(name string) sampleIndex {
	t.samples = append(t.samples, metrics.Sample{Name: name})
	return sampleIndex(len(t.samples) - 1)
}

func (t *sampleTable) read() {
	metrics.Read(t.samples)
}

func (t *sampleTable) value(i sampleIndex) metrics.Value {
	return t.samples[i].Value
}

func (t *sampleTable) uint64(i sampleIndex) uint64 {
	if v := t.samples[i].Value; v.Kind() == metrics.KindUint64 {
		return v.Uint64()
	}
	return 0
}

func (t *sampleTable) float64(i sampleIndex) float64 {
	if v := t.samples[i].Value; v.Kind() == metrics.KindFloat64 {
		return v.Float64()
	}
	return 0
}

type cpuStateReading struct {
	sample sampleIndex
	opt    metric.ObserveOption
}

type intReading struct {
	sample     sampleIndex
	instrument metric.Int64Observable
}

type runtimeObserver struct {
	mu          sync.Mutex
	samples     sampleTable
	observables []metric.Observable

	memoryUsed      goconv.MemoryUsed
	memStackOpt     metric.ObserveOption
	memOtherOpt     metric.ObserveOption
	memTotal        sampleIndex
	memHeapReleased sampleIndex
	memHeapStacks   sampleIndex

	memoryLimit    goconv.MemoryLimit
	memLimitSample sampleIndex
	processorLimit goconv.ProcessorLimit
	procLimit      sampleIndex
	configGOGC     goconv.ConfigGogc
	gogcSample     sampleIndex

	cpuTime   goconv.CPUTimeObservable
	cpuStates []cpuStateReading
	readings  []intReading
}

func newRuntimeObserver(meter metric.Meter) (*runtimeObserver, error) {
	obs := &runtimeObserver{}
	if err := obs.initMemoryAndConfig(meter); err != nil {
		return nil, err
	}
	if err := obs.initCPU(meter); err != nil {
		return nil, err
	}
	if err := obs.initReadings(meter); err != nil {
		return nil, err
	}
	return obs, nil
}

func (obs *runtimeObserver) track(inst metric.Observable) {
	obs.observables = append(obs.observables, inst)
}

func (obs *runtimeObserver) addReading(source string, inst metric.Int64Observable) {
	obs.track(inst)
	obs.readings = append(obs.readings, intReading{
		sample:     obs.samples.add(source),
		instrument: inst,
	})
}

func (obs *runtimeObserver) initMemoryAndConfig(meter metric.Meter) error {
	var err error
	if obs.memoryUsed, err = goconv.NewMemoryUsed(meter); err != nil {
		return err
	}
	if obs.memoryLimit, err = goconv.NewMemoryLimit(meter); err != nil {
		return err
	}
	if obs.processorLimit, err = goconv.NewProcessorLimit(meter); err != nil {
		return err
	}
	if obs.configGOGC, err = goconv.NewConfigGogc(meter); err != nil {
		return err
	}
	obs.track(obs.memoryUsed.Inst())
	obs.track(obs.memoryLimit.Inst())
	obs.track(obs.processorLimit.Inst())
	obs.track(obs.configGOGC.Inst())

	obs.memStackOpt = metric.WithAttributes(obs.memoryUsed.AttrMemoryType(goconv.MemoryTypeStack))
	obs.memOtherOpt = metric.WithAttributes(obs.memoryUsed.AttrMemoryType(goconv.MemoryTypeOther))
	obs.memTotal = obs.samples.add("/memory/classes/total:bytes")
	obs.memHeapReleased = obs.samples.add("/memory/classes/heap/released:bytes")
	obs.memHeapStacks = obs.samples.add("/memory/classes/heap/stacks:bytes")
	obs.memLimitSample = obs.samples.add(runtimemetrics.MetricGOMEMLIMIT)
	obs.procLimit = obs.samples.add(runtimemetrics.MetricGOMAXPROCS)
	obs.gogcSample = obs.samples.add(runtimemetrics.MetricGOGC)
	return nil
}

func (obs *runtimeObserver) initCPU(meter metric.Meter) error {
	var err error
	if obs.cpuTime, err = goconv.NewCPUTimeObservable(meter); err != nil {
		return err
	}
	obs.track(obs.cpuTime.Inst())
	obs.cpuStates = []cpuStateReading{
		{obs.samples.add("/cpu/classes/user:cpu-seconds"), metric.WithAttributes(obs.cpuTime.AttrCPUState(goconv.CPUStateUser))},
		{obs.samples.add("/cpu/classes/gc/total:cpu-seconds"), metric.WithAttributes(obs.cpuTime.AttrCPUState(goconv.CPUStateGC))},
		{obs.samples.add("/cpu/classes/scavenge/total:cpu-seconds"), metric.WithAttributes(obs.cpuTime.AttrCPUState(goconv.CPUStateScavenge))},
		{obs.samples.add("/cpu/classes/idle:cpu-seconds"), metric.WithAttributes(obs.cpuTime.AttrCPUState(goconv.CPUStateIdle))},
	}
	return nil
}

func (obs *runtimeObserver) initReadings(meter metric.Meter) error {
	memoryGCGoal, err := goconv.NewMemoryGCGoal(meter)
	if err != nil {
		return err
	}
	memoryAllocated, err := goconv.NewMemoryAllocated(meter)
	if err != nil {
		return err
	}
	gcCycles, err := goconv.NewMemoryGCCyclesObservable(meter)
	if err != nil {
		return err
	}
	goroutineCount, err := goconv.NewGoroutineCount(meter)
	if err != nil {
		return err
	}
	obs.addReading("/gc/heap/goal:bytes", memoryGCGoal.Inst())
	obs.addReading("/gc/heap/allocs:bytes", memoryAllocated.Inst())
	obs.addReading("/gc/cycles/total:gc-cycles", gcCycles.Inst())
	obs.addReading("/sched/goroutines:goroutines", goroutineCount.Inst())

	for _, g := range runtimeGauges {
		gauge, err := meter.Int64ObservableGauge(g.name, metric.WithDescription(g.description))
		if err != nil {
			return err
		}
		obs.addReading(g.source, gauge)
	}
	return nil
}

func (obs *runtimeObserver) observe(_ context.Context, o metric.Observer) error {
	obs.mu.Lock()
	defer obs.mu.Unlock()
	obs.samples.read()

	stacks, other := runtimeMemoryUsed(
		obs.samples.uint64(obs.memTotal),
		obs.samples.uint64(obs.memHeapReleased),
		obs.samples.uint64(obs.memHeapStacks),
	)
	o.ObserveInt64(obs.memoryUsed.Inst(), stacks, obs.memStackOpt)
	o.ObserveInt64(obs.memoryUsed.Inst(), other, obs.memOtherOpt)

	if limit, configured := runtimemetrics.ConfiguredMemoryLimit(obs.samples.value(obs.memLimitSample)); configured {
		o.ObserveInt64(obs.memoryLimit.Inst(), limit)
	}
	o.ObserveInt64(obs.processorLimit.Inst(), runtimemetrics.ProcessorLimit(obs.samples.value(obs.procLimit)))
	if percent, ok := runtimemetrics.GOGCPercent(obs.samples.value(obs.gogcSample)); ok {
		o.ObserveInt64(obs.configGOGC.Inst(), percent)
	}

	for _, cpu := range obs.cpuStates {
		o.ObserveFloat64(obs.cpuTime.Inst(), obs.samples.float64(cpu.sample), cpu.opt)
	}
	for _, r := range obs.readings {
		o.ObserveInt64(r.instrument, clampInt64(obs.samples.uint64(r.sample)))
	}
	return nil
}

func runtimeMemoryUsed(total, released, stacks uint64) (stackUsed, otherUsed int64) {
	used := total - min(total, released)
	other := used - min(used, stacks)
	return clampInt64(stacks), clampInt64(other)
}

func clampInt64(v uint64) int64 {
	return int64(min(v, math.MaxInt64))
}
