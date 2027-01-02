package exportworker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

// ErrRetryConflict reports that the targeted export run or River job is no
// longer in the expected attempts_exhausted/discarded state.
var ErrRetryConflict = errors.New("export_retry_conflict")

// ExhaustedAttempt identifies an attempts_exhausted export run and its
// discarded River job attempt to requeue.
type ExhaustedAttempt struct {
	// Owner is the tenant and user owning the export run.
	Owner exportjob.Actor
	// ExportID is the UUID of the failed export run.
	ExportID string
	// JobID is the River job ID bound to the export run.
	JobID int64
	// Attempt is the reviewed exhausted attempt count that must match the discarded River job.
	Attempt int
}

func (a ExhaustedAttempt) valid() bool {
	return a.Owner.Valid() && strict.ValidUUID(a.ExportID) && a.JobID > 0 && a.Attempt > 0
}

const (
	lockExhaustedSQL = generationInputSQL + `
			AND e.tenant_id = @tenant AND e.user_id = @user
			AND e.status = '` + exportjob.StateFailed + `' AND e.failure_code = '` + exportjob.FailureAttemptsExhausted + `'
			AND j.state = 'discarded' AND j.attempt = j.max_attempts
		FOR UPDATE OF e, j`

	reopenRunSQL = `UPDATE app.export_runs
		SET status = '` + exportjob.StatePending + `', failure_code = NULL, finalized_at = NULL
		WHERE export_id = $1 AND river_job_id = $2`
)

// RetryExhausted atomically verifies target's failed/discarded state, rechecks
// LockPermission and approveSnapshot, grants River one additional attempt, and
// resets the run to pending. It returns ErrRetryConflict on state mismatch and
// ErrAccessRevoked when permission is denied.
func (w Workers[T]) RetryExhausted(
	ctx context.Context,
	target ExhaustedAttempt,
	approveSnapshot func(ctx context.Context, tx pgx.Tx, filter T) error,
) error {
	if !w.canRetry() || approveSnapshot == nil || !target.valid() {
		return postgres.ErrTarget
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return err
	}
	return postgres.TransactWithWriteTimeouts(ctx, w.Pool, func(tx pgx.Tx) error {
		run, err := w.lockExhaustedRun(ctx, tx, target)
		if err != nil {
			return err
		}
		allowed, err := w.LockPermission(ctx, tx, run.owner, run.filter)
		if err != nil {
			return err
		}
		if !allowed {
			return ErrAccessRevoked
		}
		if err := approveSnapshot(ctx, tx, run.filter); err != nil {
			return err
		}
		return requeueExhaustedRun(ctx, tx, client, target)
	})
}

func (w Workers[T]) lockExhaustedRun(ctx context.Context, tx pgx.Tx, target ExhaustedAttempt) (generation[T], error) {
	row := tx.QueryRow(ctx, lockExhaustedSQL, pgx.StrictNamedArgs{
		"kind":    exportjob.GenerateArgs{}.Kind(),
		"queue":   w.Profile.Queue,
		"export":  target.ExportID,
		"job":     target.JobID,
		"attempt": target.Attempt,
		"tenant":  target.Owner.TenantID,
		"user":    target.Owner.UserID,
	})
	run, err := w.readGeneration(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return generation[T]{}, ErrRetryConflict
	}
	return run, err
}

func requeueExhaustedRun(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], target ExhaustedAttempt) error {
	job, err := client.JobRetryTx(ctx, tx, target.JobID)
	if err != nil {
		return err
	}
	if job == nil || job.ID != target.JobID || job.State != rivertype.JobStateAvailable || job.MaxAttempts != target.Attempt+1 {
		return ErrRetryConflict
	}
	tag, err := tx.Exec(ctx, reopenRunSQL, target.ExportID, target.JobID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrRetryConflict
	}
	return nil
}
