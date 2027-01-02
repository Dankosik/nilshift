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
	"example.com/backend/internal/platform/service/ctxerr"
)

type boundWorker struct {
	pool   *pgxpool.Pool
	store  *s3store.Store
	policy Policy
}

type dueClaim struct {
	key     string
	retryAt time.Time
}

type runResult struct {
	report         Report
	measuredExpiry bool
}

func (w *boundWorker) runJob[T river.JobArgs](ctx context.Context, job *river.Job[T]) error {
	result, err := w.run(ctx, defaultJobBatchLimit, jobs.DefaultJobTimeout)
	if errors.Is(err, context.DeadlineExceeded) {
		err = errTimeout
	}
	w.logAttempt(ctx, job.ID, job.Attempt, result, err)
	return err
}

func (w *boundWorker) logAttempt(ctx context.Context, jobID int64, attempt int, result runResult, err error) {
	outcome := "ok"
	if err != nil {
		outcome = err.Error()
	}
	var age slog.Attr
	if result.measuredExpiry {
		age = slog.Float64("oldest_due_seconds", result.report.OldestDueSeconds)
	}
	slog.InfoContext(ctx, "attachment cleanup",
		"job_id", jobID,
		"attempt", attempt,
		"outcome", outcome,
		"deleting", w.store != nil,
		"expired", result.report.Expired,
		"candidates", result.report.Candidates,
		"deleted", result.report.Deleted,
		age,
	)
}

func (w *boundWorker) runBatch(ctx context.Context, limit int) (Report, error) {
	if limit < 1 {
		return Report{}, jobs.ErrConfig
	}
	entryBudget := jobs.DefaultJobTimeout
	if deadline, ok := ctx.Deadline(); ok {
		entryBudget = min(entryBudget, time.Until(deadline))
	}
	ctx, cancel := context.WithTimeout(ctx, jobs.DefaultJobTimeout)
	defer cancel()
	result, err := w.run(ctx, limit, entryBudget)
	return result.report, err
}

func (w *boundWorker) run(ctx context.Context, limit int, entryBudget time.Duration) (runResult, error) {
	if w.store == nil {
		report, err := w.preview(ctx)
		return runResult{report: report}, err
	}
	report, err := w.expire(ctx)
	if err != nil {
		return runResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return runResult{report: report, measuredExpiry: true}, err
	}
	if entryBudget < w.store.RequestTimeout() {
		return runResult{report: report, measuredExpiry: true}, context.DeadlineExceeded
	}
	report, err = w.deleteDue(ctx, report, limit)
	return runResult{report: report, measuredExpiry: true}, err
}

func (w *boundWorker) preview(ctx context.Context) (Report, error) {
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

func (w *boundWorker) expire(ctx context.Context) (Report, error) {
	var report Report
	err := postgres.Transact(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		report.Expiry, err = w.policy.ExpireTx(ctx, tx, expireBatchLimit)
		return err
	})
	if err != nil {
		return Report{}, databaseFailure(ctx, err)
	}
	return report, nil
}

func (w *boundWorker) deleteDue(ctx context.Context, report Report, limit int) (Report, error) {
	deadline, hasDeadline := ctx.Deadline()
	var outcome deleteOutcome

	for attempt := range limit {
		if err := ctx.Err(); err != nil {
			return report, outcome.abort(err)
		}
		if attempt > 0 && hasDeadline && time.Until(deadline) < w.store.RequestTimeout() {
			break
		}

		claim, found, err := w.claimDue(ctx)
		if err != nil {
			return report, outcome.abort(err)
		}
		if !found {
			break
		}
		report.Candidates++

		if err := w.store.Delete(ctx, claim.key); err != nil {
			outcome.record(err)
			continue
		}
		report.Deleted++

		if err := w.postponeClaim(ctx, claim); err != nil {
			return report, outcome.abort(err)
		}
	}
	return report, outcome.err
}

func (w *boundWorker) claimDue(ctx context.Context) (dueClaim, bool, error) {
	var claim dueClaim
	err := w.pool.QueryRow(ctx, claimDueSQL).Scan(&claim.key, &claim.retryAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return dueClaim{}, false, nil
	}
	if err != nil {
		return dueClaim{}, false, databaseFailure(ctx, err)
	}
	return claim, true, nil
}

func (w *boundWorker) postponeClaim(ctx context.Context, claim dueClaim) error {
	if _, err := w.pool.Exec(ctx, postponeClaimSQL, claim.key, claim.retryAt); err != nil {
		return databaseFailure(ctx, err)
	}
	return nil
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

type deleteOutcome struct {
	err error
}

func (o *deleteOutcome) record(err error) {
	if errors.Is(err, fs.ErrPermission) {
		if o.err == nil {
			o.err = ErrDeleteDenied
		}
		return
	}
	o.err = ErrDeleteUnknown
}

func (o *deleteOutcome) abort(err error) error {
	if errors.Is(o.err, ErrDeleteUnknown) {
		return o.err
	}
	return err
}

const claimDueSQL = `WITH due AS (
	SELECT object_key
	FROM app.file_cleanup
	WHERE next_cleanup_at <= statement_timestamp()
	ORDER BY next_cleanup_at
	LIMIT 1
	FOR UPDATE SKIP LOCKED
)
UPDATE app.file_cleanup u
SET next_cleanup_at = clock_timestamp() + interval '1 minute'
FROM due
WHERE u.object_key = due.object_key
RETURNING u.object_key, u.next_cleanup_at`

const postponeClaimSQL = `UPDATE app.file_cleanup
SET next_cleanup_at = clock_timestamp() + interval '1 day'
WHERE object_key = $1
	AND next_cleanup_at = $2`
