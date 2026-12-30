package runtimemetrics

import (
	"math"
	"runtime/metrics"
)

const (
	MetricGOMAXPROCS = "/sched/gomaxprocs:threads"
	MetricGOGC       = "/gc/gogc:percent"
	MetricGOMEMLIMIT = "/gc/gomemlimit:bytes"

	gogcDisabled     = -1
	memoryLimitUnset = math.MaxInt64
)

func ProcessorLimit(v metrics.Value) int64 {
	if v.Kind() != metrics.KindUint64 {
		return 0
	}
	return int64(min(v.Uint64(), math.MaxInt64))
}

func GOGCPercent(v metrics.Value) (int64, bool) {
	if v.Kind() != metrics.KindUint64 {
		return 0, false
	}
	percent := v.Uint64()
	if percent > math.MaxInt64 {
		return gogcDisabled, true
	}
	return int64(percent), true
}

func ConfiguredMemoryLimit(v metrics.Value) (int64, bool) {
	if v.Kind() != metrics.KindUint64 {
		return 0, false
	}
	limit := v.Uint64()
	if limit >= memoryLimitUnset {
		return 0, false
	}
	return int64(limit), true
}
