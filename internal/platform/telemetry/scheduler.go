package telemetry

import (
	"context"
	"math"
	"runtime/metrics"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/semconv/v1.45.0/goconv"
)

const metricScheduleLatencies = "/sched/latencies:seconds"

var scheduleLatencyTargets = [...]float64{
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
	samples   [1]metrics.Sample
}

// NewSchedulerLatencyProducer returns a concurrency-safe OpenTelemetry metric
// SDK Producer that reads /sched/latencies:seconds from runtime/metrics and
// rebins it into a cumulative go.schedule.duration histogram (0.1 ms to 1 s).
func NewSchedulerLatencyProducer() sdkmetric.Producer {
	return &schedulerLatencyProducer{
		startTime: time.Now(),
		samples:   [1]metrics.Sample{{Name: metricScheduleLatencies}},
	}
}

func (p *schedulerLatencyProducer) Produce(context.Context) ([]metricdata.ScopeMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	metrics.Read(p.samples[:])
	v := p.samples[0].Value
	if v.Kind() != metrics.KindFloat64Histogram {
		return nil, nil
	}
	dp, ok := rebinRuntimeHistogram(v.Float64Histogram(), scheduleLatencyTargets[:], p.startTime, time.Now())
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
