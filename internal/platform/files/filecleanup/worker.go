// Package filecleanup runs periodic River jobs or bound batches that expire
// file reservations and delete due objects from S3 storage.
package filecleanup

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/ctxerr"
)

// Config configures the file cleanup worker and S3 client.
type Config struct {
	jobs.Config `yaml:",inline"`
	S3          s3store.Config `yaml:"S3"`
	// HistoryVerified must be true to confirm cleanup history invariants were checked before enabling the worker.
	HistoryVerified bool `yaml:"HistoryVerified"`
	// DeleteObjects enables S3 deletion and reservation expiry; when false, the worker runs read-only PreviewSQL only.
	DeleteObjects bool `yaml:"DeleteObjects"`
}

// Policy supplies product-specific access checks, reservation expiry, and
// dry-run preview queries for file cleanup.
type Policy struct {
	// CheckAccess verifies product table privileges during registration and Bind.
	CheckAccess func(context.Context, *pgxpool.Pool) error
	// ExpireTx expires up to limit overdue reservations inside tx and reports backlog metrics.
	ExpireTx func(context.Context, pgx.Tx, int) (Expiry, error)
	// PreviewSQL counts cleanup candidates inside a read-only transaction when DeleteObjects is false.
	PreviewSQL string
}

// Worker coordinates reservation expiration and S3 object deletion against
// app.file_cleanup.
type Worker struct {
	pool   *pgxpool.Pool
	store  *s3store.Store
	policy Policy
}

// Open validates c and policy, constructs an S3 store when DeleteObjects is
// enabled (registering idle-connection cleanup on scope), and returns a Worker.
// When DeleteObjects is true, S3.RequestTimeoutMillis must be strictly less
// than jobs.DefaultJobTimeout.
func Open(scope *proc.Scope, c Config, policy Policy) (*Worker, error) {
	if !c.HistoryVerified {
		return nil, jobs.ErrConfig.Field("HistoryVerified", configerr.Required)
	}
	if policy.CheckAccess == nil || policy.PreviewSQL == "" || c.DeleteObjects && policy.ExpireTx == nil {
		return nil, jobs.ErrRegistry
	}
	if !c.DeleteObjects {
		return &Worker{policy: policy}, nil
	}
	if c.S3.RequestTimeoutMillis >= jobs.DefaultJobTimeout.Milliseconds() {
		return nil, jobs.ErrConfig.Field("S3.RequestTimeoutMillis", configerr.Conflict)
	}
	store, err := s3store.New(c.S3)
	if err != nil {
		return nil, errors.Join(jobs.ErrConfig, err)
	}
	if err := scope.OwnClose(store.CloseIdleConnections); err != nil {
		return nil, err
	}
	return &Worker{store: store, policy: policy}, nil
}

// Register adds least-privilege access checks on app.file_cleanup, registers a
// single-concurrency cleanup worker for job type T on queue, and schedules it
// every minute.
func Register[T river.JobArgs](registry *jobs.Registry, queue string, pool *pgxpool.Pool, worker *Worker) error {
	if registry == nil || pool == nil || worker == nil || worker.policy.CheckAccess == nil || queue == "" {
		return jobs.ErrRegistry
	}
	w := *worker
	w.pool = pool
	registry.Require(func(ctx context.Context) error { return w.checkAccess(ctx, pool) })
	jobs.Register(registry, queue, 1, river.WorkFunc(w.runJob[T]))
	jobs.RegisterPeriodic[T](registry, queue, time.Minute)
	return nil
}

func (w *Worker) checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := w.policy.CheckAccess(ctx, pool); err != nil {
		return err
	}
	return jobs.CheckAccess(ctx, pool, `SELECT coalesce((SELECT has_table_privilege(c.oid,'SELECT')
 AND has_column_privilege(c.oid,'next_cleanup_at','UPDATE')
 AND NOT has_column_privilege(c.oid,'object_key','UPDATE')
 AND NOT has_table_privilege(c.oid,'DELETE,INSERT')
 FROM pg_catalog.pg_class c WHERE c.oid = to_regclass('app.file_cleanup')), false)`)
}

// Batch runs one bounded cleanup pass deleting at most limit due objects under
// jobs.DefaultJobTimeout.
type Batch func(ctx context.Context, limit int) (Report, error)

// Bind verifies database privileges on pool and returns a Batch runner for
// direct invocation outside River.
func (w *Worker) Bind(ctx context.Context, pool *pgxpool.Pool) (Batch, error) {
	if w == nil || w.policy.CheckAccess == nil || pool == nil {
		return nil, jobs.ErrRegistry
	}
	if err := w.checkAccess(ctx, pool); err != nil {
		return nil, err
	}
	bound := *w
	bound.pool = pool
	return bound.runBatch, nil
}

type failure string

func (e failure) Error() string     { return string(e) }
func (e failure) JobReason() string { return string(e) }

const (
	errDatabase failure = "attachment_database_failure"
	errTimeout  failure = "attachment_cleanup_timeout"
	// ErrDeleteDenied indicates S3 rejected object deletion with permission denied.
	ErrDeleteDenied failure = "attachment_delete_denied"
	// ErrDeleteUnknown indicates S3 object deletion ended with an unconfirmed or unexpected error.
	ErrDeleteUnknown failure = "attachment_delete_unknown"
)

// Expiry summarizes reservations expired in one cleanup pass and the age in
// seconds of the oldest still-due entry.
type Expiry struct {
	Expired          int64
	OldestDueSeconds float64
}

// Report summarizes reservation expiries, claimed candidates, and confirmed S3
// deletions from one cleanup pass.
type Report struct {
	Expiry
	Candidates, Deleted int
}

func (w *Worker) runJob[T river.JobArgs](ctx context.Context, job *river.Job[T]) error {
	report, err := w.run(ctx, 64, jobs.DefaultJobTimeout)
	if errors.Is(err, context.DeadlineExceeded) {
		err = errTimeout
	}
	outcome := "ok"
	if err != nil {
		outcome = err.Error()
	}
	var age slog.Attr
	if w.store != nil && (err == nil || report != (Report{})) {
		age = slog.Float64("oldest_due_seconds", report.OldestDueSeconds)
	}
	slog.InfoContext(ctx, "attachment cleanup",
		"job_id", job.ID, "attempt", job.Attempt, "outcome", outcome, "deleting", w.store != nil,
		"expired", report.Expired, "candidates", report.Candidates, "deleted", report.Deleted, age)
	return err
}

func (w *Worker) runBatch(ctx context.Context, limit int) (Report, error) {
	if limit < 1 {
		return Report{}, jobs.ErrConfig
	}
	budget := jobs.DefaultJobTimeout
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline))
	}
	ctx, cancel := context.WithTimeout(ctx, jobs.DefaultJobTimeout)
	defer cancel()
	return w.run(ctx, limit, budget)
}

func (w *Worker) run(ctx context.Context, limit int, budget time.Duration) (Report, error) {
	if w.store == nil {
		return w.preview(ctx)
	}
	report, err := w.expire(ctx)
	if err != nil {
		return Report{}, err
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	if budget < w.store.RequestTimeout() {
		return report, context.DeadlineExceeded
	}
	return w.deleteDue(ctx, report, limit)
}

func (w *Worker) preview(ctx context.Context) (Report, error) {
	var report Report
	err := postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET TRANSACTION READ ONLY"); err != nil {
			return err
		}
		return tx.QueryRow(ctx, w.policy.PreviewSQL).Scan(&report.Candidates)
	})
	if err != nil {
		return Report{}, databaseFailure(ctx, err)
	}
	return report, nil
}

func (w *Worker) expire(ctx context.Context) (Report, error) {
	var report Report
	err := postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		report.Expiry, err = w.policy.ExpireTx(ctx, tx, 100)
		return err
	})
	if err != nil {
		return Report{}, databaseFailure(ctx, err)
	}
	return report, nil
}

func databaseFailure(ctx context.Context, err error) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return postgres.ErrCommitUnknown
	}
	if ctxerr.Only(ctx, err) {
		return ctx.Err()
	}
	return errDatabase
}

func (w *Worker) deleteDue(ctx context.Context, report Report, limit int) (Report, error) {
	deadline, _ := ctx.Deadline()
	var outcome error
	stop := func(err error) (Report, error) {
		if errors.Is(outcome, ErrDeleteUnknown) {
			return report, outcome
		}
		return report, err
	}
	for attempt := range limit {
		if err := ctx.Err(); err != nil {
			return stop(err)
		}
		if attempt > 0 && time.Until(deadline) < w.store.RequestTimeout() {
			break
		}

		var key string
		var retryAt time.Time
		err := w.pool.QueryRow(ctx, claimDueSQL).Scan(&key, &retryAt)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			return stop(databaseFailure(ctx, err))
		}
		report.Candidates++

		err = w.store.Delete(ctx, key)
		switch {
		case err == nil:
			report.Deleted++
			if _, err := w.pool.Exec(ctx, postponeClaimSQL, key, retryAt); err != nil {
				return stop(databaseFailure(ctx, err))
			}
		case errors.Is(err, fs.ErrPermission):
			if outcome == nil {
				outcome = ErrDeleteDenied
			}
		default:
			outcome = ErrDeleteUnknown
		}
	}
	return report, outcome
}

const claimDueSQL = `WITH due AS (
    SELECT object_key FROM app.file_cleanup WHERE next_cleanup_at<=statement_timestamp()
    ORDER BY next_cleanup_at LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE app.file_cleanup u SET next_cleanup_at=clock_timestamp()+interval '1 minute'
FROM due WHERE u.object_key=due.object_key
RETURNING u.object_key,u.next_cleanup_at`

const postponeClaimSQL = `UPDATE app.file_cleanup SET next_cleanup_at=clock_timestamp()+interval '1 day'
WHERE object_key=$1 AND next_cleanup_at=$2`
