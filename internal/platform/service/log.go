package service

import (
	"context"
	"log/slog"
	goruntime "runtime"
	"runtime/metrics"

	"example.com/backend/internal/platform/internal/runtimemetrics"
)

func LogRuntime(ctx context.Context, role string) {
	const (
		procs = iota
		gc
		memory
	)
	samples := [...]metrics.Sample{
		procs:  {Name: runtimemetrics.MetricGOMAXPROCS},
		gc:     {Name: runtimemetrics.MetricGOGC},
		memory: {Name: runtimemetrics.MetricGOMEMLIMIT},
	}
	metrics.Read(samples[:])

	gomaxprocs := runtimemetrics.ProcessorLimit(samples[procs].Value)
	gogc, _ := runtimemetrics.GOGCPercent(samples[gc].Value)
	memLimit, configured := runtimemetrics.ConfiguredMemoryLimit(samples[memory].Value)

	attrs := make([]slog.Attr, 0, 6)
	if role != "" {
		attrs = append(attrs, slog.String("role", role))
	}
	attrs = append(attrs,
		slog.String("go_version", goruntime.Version()),
		slog.Int64("gomaxprocs", gomaxprocs),
		slog.Int64("gogc", gogc),
		slog.Bool("gomemlimit_configured", configured),
	)
	if configured {
		attrs = append(attrs, slog.Int64("gomemlimit_bytes", memLimit))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "process_runtime", attrs...)
}
