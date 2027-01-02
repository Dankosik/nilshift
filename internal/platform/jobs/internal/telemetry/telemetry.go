package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

const ScopeName = "example.com/backend/internal/platform/jobs"

type attemptMetrics struct {
	attempts metric.Int64Counter
	duration metric.Float64Histogram
}

var jobMetrics = otelmetric.Bind(ScopeName, func(meter metric.Meter) (attemptMetrics, error) {
	attempts, countErr := meter.Int64Counter("jobs_attempts_total")
	duration, durationErr := meter.Float64Histogram("jobs_attempt_duration_seconds",
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	return attemptMetrics{attempts, duration}, errors.Join(countErr, durationErr)
})

type Attempt struct {
	Start     time.Time
	Elapsed   time.Duration
	Outcome   string
	Reason    string
	Exhausted bool
}

func RecordAttempt(ctx context.Context, job *rivertype.JobRow, attempt Attempt) {
	metrics, _ := jobMetrics()
	if metrics.attempts != nil {
		metrics.attempts.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
			attribute.String("job.queue", job.Queue),
			attribute.String("job.kind", job.Kind),
			attribute.String("job.outcome", attempt.Outcome),
			attribute.Bool("job.exhausted", attempt.Exhausted),
		)))
	}
	if metrics.duration != nil {
		metrics.duration.Record(ctx, attempt.Elapsed.Seconds(), metric.WithAttributeSet(attribute.NewSet(
			attribute.String("job.queue", job.Queue),
			attribute.String("job.kind", job.Kind),
			attribute.String("job.outcome", attempt.Outcome),
		)))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "river attempt",
		slog.Int64("job_id", job.ID),
		slog.String("queue", job.Queue),
		slog.String("kind", job.Kind),
		slog.Int("attempt", job.Attempt),
		slog.Int("max_attempts", job.MaxAttempts),
		slog.Bool("exhausted", attempt.Exhausted),
		slog.String("outcome", attempt.Outcome),
		slog.String("reason", attempt.Reason),
		slog.Int64("overdue_ms", max(0, attempt.Start.Sub(job.ScheduledAt).Milliseconds())),
		slog.Duration("duration", attempt.Elapsed),
	)
}
