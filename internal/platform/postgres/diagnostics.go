package postgres

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/telemetry/otelmetric"
)

const dbScopeName = "example.com/backend/internal/platform/postgres"

// Kind classifies a PostgreSQL failure into a coarse operational category.
type Kind uint8

const (
	// Other covers nil errors and errors outside the recognized categories.
	Other Kind = iota
	// Unavailable covers transient pool, transport, lock, auth, or shutdown failures.
	Unavailable
	// Timeout covers deadline expiration and PostgreSQL query cancellation (57014).
	Timeout
	// Canceled covers caller context cancellation.
	Canceled
	// Target covers ErrTarget verification and access failures.
	Target
	// UniqueViolation covers PostgreSQL unique constraint violations (23505).
	UniqueViolation
)

const (
	// CauseConnection identifies low-level network or closed-connection causes.
	CauseConnection = "connection"
	// CauseTrust identifies TLS certificate verification causes.
	CauseTrust = "trust"
)

type sourceFailureError struct {
	sentinel error
	kind     Kind
	cause    string
	deadline bool
}

func (e sourceFailureError) Error() string { return e.sentinel.Error() }
func (e sourceFailureError) Unwrap() error { return e.sentinel }
func (e sourceFailureError) Is(target error) bool {
	return e.deadline && target == context.DeadlineExceeded
}

// SourceFailure maps a PostgreSQL error to context.Canceled, timedOut, or
// unavailable while preserving its Kind and cause for Classify. Timeout errors
// derived from context.DeadlineExceeded still match context.DeadlineExceeded.
// Returns ErrTarget if timedOut or unavailable is nil.
func SourceFailure(ctx context.Context, err, timedOut, unavailable error) error {
	if err == nil {
		return nil
	}
	if timedOut == nil || unavailable == nil {
		return ErrTarget
	}
	kind, cause := Classify(ctx, err)
	switch kind {
	case Canceled:
		return context.Canceled
	case Timeout:
		return sourceFailureError{sentinel: timedOut, kind: kind, cause: cause, deadline: errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)}
	case Unavailable:
		return sourceFailureError{sentinel: unavailable, kind: kind, cause: cause}
	default:
		return unavailable
	}
}

// Classify returns the operational Kind and machine-readable cause (SQLSTATE or
// category label) for err, preferring ctx.Err() when err is non-nil and ctx has
// expired.
func Classify(ctx context.Context, err error) (kind Kind, cause string) {
	if interrupted := ctx.Err(); err != nil && interrupted != nil {
		err = interrupted
	}
	if failure, ok := errors.AsType[sourceFailureError](err); ok {
		return failure.kind, failure.cause
	}
	kind, cause = classifyError(err)
	if _, ok := errors.AsType[poolAcquireError](err); ok {
		return Unavailable, cause
	}
	return kind, cause
}

// IsConnectionTimeout reports whether err timed out while opening or verifying
// a PostgreSQL session.
func IsConnectionTimeout(err error) bool {
	if errors.Is(err, errSessionTimeout) {
		return true
	}
	connect, _ := errors.AsType[*pgconn.ConnectError](err)
	return connect != nil && pgconn.Timeout(connect)
}

// StartupCause returns a redacted machine-readable startup failure label for err.
func StartupCause(err error) string {
	kind, cause := Classify(context.Background(), err)
	switch kind {
	case Timeout:
		return "postgres_timeout"
	case Unavailable:
		switch cause {
		case pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification:
			return "postgres_authentication_failed"
		case pgerrcode.InsufficientPrivilege:
			return "postgres_access_denied"
		case pgerrcode.LockNotAvailable:
			return "postgres_lock_unavailable"
		case CauseTrust:
			return "postgres_trust_failed"
		default:
			return "postgres_unavailable"
		}
	default:
		return "unexpected_error"
	}
}

func classifyError(err error) (Kind, string) {
	switch {
	case err == nil:
		return Other, "none"
	case errors.Is(err, context.Canceled):
		return Canceled, "canceled"
	case errors.Is(err, ErrAcquireTimeout):
		return Unavailable, "deadline"
	case errors.Is(err, context.DeadlineExceeded), pgconn.Timeout(err):
		return Timeout, "deadline"
	case errors.Is(err, ErrTarget):
		return Target, "target"
	case errors.Is(err, pgconn.ErrConnClosed), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return Unavailable, CauseConnection
	}
	if pg, _ := errors.AsType[*pgconn.PgError](err); pg != nil {
		switch pg.Code {
		case pgerrcode.SerializationFailure, pgerrcode.DeadlockDetected, pgerrcode.ReadOnlySQLTransaction,
			pgerrcode.InsufficientPrivilege, pgerrcode.UndefinedTable, pgerrcode.UndefinedColumn,
			pgerrcode.TooManyConnections, pgerrcode.LockNotAvailable,
			pgerrcode.AdminShutdown, pgerrcode.CrashShutdown, pgerrcode.CannotConnectNow,
			pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification, pgerrcode.InvalidCatalogName:
			return Unavailable, pg.Code
		case pgerrcode.QueryCanceled:
			return Timeout, pg.Code
		case pgerrcode.UniqueViolation:
			return UniqueViolation, pg.Code
		}
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return Unavailable, CauseTrust
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return Unavailable, CauseConnection
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return Unavailable, CauseConnection
	}
	return Other, "failed"
}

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

// TechnicalOutcome classifies err into a Kind, db.outcome label (ok,
// outcome_unknown, aborted, canceled, timeout, unavailable, failed), and cause.
func TechnicalOutcome(ctx context.Context, err error) (kind Kind, outcome, cause string) {
	if err == nil {
		return Other, "ok", "none"
	}
	if errors.Is(err, ErrCommitUnknown) {
		kind, cause = Classify(context.WithoutCancel(ctx), err)
		return kind, "outcome_unknown", cause
	}
	if errors.Is(err, ErrCommitAborted) {
		kind, cause = Classify(context.WithoutCancel(ctx), err)
		return kind, "aborted", cause
	}
	kind, cause = Classify(ctx, err)
	switch kind {
	case Canceled:
		return kind, "canceled", cause
	case Timeout:
		return kind, "timeout", cause
	case Unavailable, Target:
		return kind, "unavailable", cause
	default:
		return kind, "failed", cause
	}
}

// Acquire obtains a pooled connection within maxWait, recording an acquire
// observation on failure or whenever acquisition lasts at least slowThreshold.
func (o Observer) Acquire(ctx context.Context, maxWait, slowThreshold time.Duration) (*pgxpool.Conn, error) {
	start := time.Now()
	conn, err := acquire(ctx, o.Pool, maxWait)
	if err != nil {
		return nil, o.Observe(ctx, "acquire", start, err)
	}
	elapsed := time.Since(start)
	if slowThreshold <= 0 || elapsed >= slowThreshold {
		handedOff := false
		defer func() {
			if !handedOff {
				conn.Release()
			}
		}()
		o.emit(ctx, "acquire", elapsed, "ok", "none")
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

func (o Observer) emit(ctx context.Context, phase string, elapsed time.Duration, outcome, cause string) {
	if o.Pool == nil {
		return
	}
	metrics, _ := dbMetrics()
	attrs := metric.WithAttributeSet(attribute.NewSet(
		attribute.String("db.phase", phase),
		attribute.String("db.outcome", outcome),
		attribute.String("db.cause", cause),
	))
	metrics.operations.Add(ctx, 1, attrs)
	metrics.duration.Record(ctx, elapsed.Seconds(), attrs)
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
	reg, err := meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		stat := pool.Stat()
		obs.ObserveInt64(conns, int64(stat.AcquiredConns()), metric.WithAttributes(roleAttr, attribute.String("state", "acquired")))
		obs.ObserveInt64(conns, int64(stat.IdleConns()), metric.WithAttributes(roleAttr, attribute.String("state", "idle")))
		obs.ObserveInt64(conns, int64(stat.ConstructingConns()), metric.WithAttributes(roleAttr, attribute.String("state", "constructing")))
		obs.ObserveInt64(conns, int64(stat.MaxConns()), metric.WithAttributes(roleAttr, attribute.String("state", "max")))
		obs.ObserveInt64(canceled, stat.CanceledAcquireCount(), metric.WithAttributes(roleAttr))
		obs.ObserveFloat64(emptyWait, stat.EmptyAcquireWaitTime().Seconds(), metric.WithAttributes(roleAttr))
		return nil
	}, conns, canceled, emptyWait)
	if err != nil {
		return func() {}
	}
	return func() { _ = reg.Unregister() }
}
