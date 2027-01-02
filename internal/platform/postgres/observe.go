package postgres

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

const (
	dbScopeName = "example.com/backend/internal/platform/postgres"

	phaseAcquire      = "acquire"
	phaseBegin        = "begin"
	phaseLookup       = "lookup"
	phaseReplay       = "replay"
	phaseWrite        = "write"
	phaseBeforeCommit = "before_commit"
	phaseCommit       = "commit"
	phaseRollback     = "rollback"
	phaseTableAccess  = "table_access"
)

// Result describes the mapped telemetry outcome, cause, and returned error from
// Observer.MapError.
type Result struct {
	// Outcome is the db.outcome metric and log attribute value.
	Outcome string
	// Cause is the db.cause metric and log attribute value.
	Cause string
	// Err replaces the observed error when non-nil.
	Err error
}

// Observer records PostgreSQL operation metrics and structured pool logs.
type Observer struct {
	// Pool is the pgxpool.Pool used for acquisitions, access checks, and pool stats.
	Pool *pgxpool.Pool
	// Message is the slog event message; when empty, metrics still record without logging.
	Message string
	// MapError optionally maps non-nil errors to domain outcomes and replacement errors.
	MapError func(ctx context.Context, err error) Result
}

// Acquire obtains a pooled connection within maxWait, recording an acquire
// observation on failure or whenever acquisition lasts at least slowThreshold.
func (o Observer) Acquire(ctx context.Context, maxWait, slowThreshold time.Duration) (*pgxpool.Conn, error) {
	start := time.Now()
	conn, err := acquire(ctx, o.Pool, maxWait)
	if err != nil {
		return nil, o.Observe(ctx, phaseAcquire, start, err)
	}
	elapsed := time.Since(start)
	if slowThreshold <= 0 || elapsed >= slowThreshold {
		handedOff := false
		defer func() {
			if !handedOff {
				conn.Release()
			}
		}()
		o.emit(ctx, phaseAcquire, elapsed, outcomeOK, causeNone)
		handedOff = true
	}
	return conn, nil
}

// CheckAccess runs CheckAccess against o.Pool and observes the result under phase.
func (o Observer) CheckAccess(ctx context.Context, phase, query string, args ...any) error {
	start := time.Now()
	err := CheckAccess(ctx, o.Pool, query, args...)
	return o.Observe(ctx, phase, start, err)
}

// Observe records duration and outcome metrics for phase starting at start,
// applying o.MapError when configured and err is non-nil.
func (o Observer) Observe(ctx context.Context, phase string, start time.Time, err error) error {
	return o.observe(ctx, phase, time.Since(start), err)
}

func (o Observer) observe(ctx context.Context, phase string, elapsed time.Duration, err error) error {
	if err != nil && o.MapError != nil {
		res := o.MapError(ctx, err)
		o.emit(ctx, phase, elapsed, res.Outcome, res.Cause)
		return cmp.Or(res.Err, err)
	}
	o.emitTechnical(ctx, phase, elapsed, err)
	return err
}

func (o Observer) emitTechnical(ctx context.Context, phase string, elapsed time.Duration, err error) {
	_, outcome, cause := TechnicalOutcome(ctx, err)
	o.emit(ctx, phase, elapsed, outcome, cause)
}

func (o Observer) emit(ctx context.Context, phase string, elapsed time.Duration, outcome, cause string) {
	if o.Pool == nil {
		return
	}
	if metrics, err := dbMetrics(); err == nil {
		attrs := metric.WithAttributeSet(attribute.NewSet(
			attribute.String("db.phase", phase),
			attribute.String("db.outcome", outcome),
			attribute.String("db.cause", cause),
		))
		metrics.operations.Add(ctx, 1, attrs)
		metrics.duration.Record(ctx, elapsed.Seconds(), attrs)
	}
	if o.Message == "" {
		return
	}
	stat := o.Pool.Stat()
	slog.LogAttrs(ctx, slog.LevelInfo, o.Message,
		slog.String("phase", phase),
		slog.String("outcome", outcome),
		slog.String("cause", cause),
		slog.Duration("duration", elapsed),
		slog.Int("acquired", int(stat.AcquiredConns())),
		slog.Int("idle", int(stat.IdleConns())),
		slog.Int("constructing", int(stat.ConstructingConns())),
		slog.Int("max", int(stat.MaxConns())),
		slog.Int64("canceled_acquires", stat.CanceledAcquireCount()),
		slog.Int64("empty_wait_ms", stat.EmptyAcquireWaitTime().Milliseconds()),
	)
}

type operationMetrics struct {
	operations metric.Int64Counter
	duration   metric.Float64Histogram
	commits    metric.Int64Counter
}

var dbMetrics = otelmetric.Bind(dbScopeName, func(meter metric.Meter) (operationMetrics, error) {
	operations, opsErr := meter.Int64Counter("db_operations_total")
	duration, durationErr := meter.Float64Histogram("db_operation_duration_seconds",
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5))
	commits, commitErr := meter.Int64Counter("db_commit_outcomes_total")
	return operationMetrics{operations, duration, commits}, errors.Join(opsErr, durationErr, commitErr)
})

func recordCommit(ctx context.Context, err error) {
	_, outcome, _ := TechnicalOutcome(ctx, err)
	if metrics, bindErr := dbMetrics(); bindErr == nil {
		metrics.commits.Add(ctx, 1, metric.WithAttributes(attribute.String("db.outcome", outcome)))
	}
}

// ObservePool registers OpenTelemetry observable gauges and counters for pool
// stats tagged with db.pool.role=role, returning an unregister function. If
// pool is nil or role is empty, ObservePool returns a no-op unregister function.
func ObservePool(pool *pgxpool.Pool, role string) (unregister func()) {
	if pool == nil || role == "" {
		return func() {}
	}
	meter := otel.GetMeterProvider().Meter(dbScopeName)
	conns, err := meter.Int64ObservableGauge("db_pool_connections")
	if err != nil {
		return func() {}
	}
	canceled, err := meter.Int64ObservableCounter("db_pool_acquire_canceled_total")
	if err != nil {
		return func() {}
	}
	emptyWait, err := meter.Float64ObservableCounter("db_pool_empty_wait_seconds_total")
	if err != nil {
		return func() {}
	}
	roleAttr := attribute.String("db.pool.role", role)
	roleOpt := metric.WithAttributeSet(attribute.NewSet(roleAttr))
	acquiredOpt := metric.WithAttributeSet(attribute.NewSet(roleAttr, attribute.String("state", "acquired")))
	idleOpt := metric.WithAttributeSet(attribute.NewSet(roleAttr, attribute.String("state", "idle")))
	constructingOpt := metric.WithAttributeSet(attribute.NewSet(roleAttr, attribute.String("state", "constructing")))
	maxOpt := metric.WithAttributeSet(attribute.NewSet(roleAttr, attribute.String("state", "max")))
	reg, err := meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		stat := pool.Stat()
		obs.ObserveInt64(conns, int64(stat.AcquiredConns()), acquiredOpt)
		obs.ObserveInt64(conns, int64(stat.IdleConns()), idleOpt)
		obs.ObserveInt64(conns, int64(stat.ConstructingConns()), constructingOpt)
		obs.ObserveInt64(conns, int64(stat.MaxConns()), maxOpt)
		obs.ObserveInt64(canceled, stat.CanceledAcquireCount(), roleOpt)
		obs.ObserveFloat64(emptyWait, stat.EmptyAcquireWaitTime().Seconds(), roleOpt)
		return nil
	}, conns, canceled, emptyWait)
	if err != nil {
		return func() {}
	}
	return func() { _ = reg.Unregister() }
}
