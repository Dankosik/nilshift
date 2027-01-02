package exportworker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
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
	Owner    exportjob.Actor
	ExportID string
	JobID    int64
	Attempt  int
}

func (a ExhaustedAttempt) valid() bool {
	return strict.ValidUUID(a.Owner.TenantID) && strict.ValidUUID(a.Owner.UserID) &&
		strict.ValidUUID(a.ExportID) && a.JobID > 0 && a.Attempt > 0
}

const lockExhausted = generationInput + `
		AND e.tenant_id=@tenant AND e.user_id=@user
		AND e.status='failed' AND e.failure_code='attempts_exhausted'
		AND j.state='discarded' AND j.attempt=j.max_attempts
	FOR UPDATE OF e, j`

// RetryExhausted atomically verifies target's failed/discarded state, rechecks
// LockPermission and approveSnapshot, grants River one additional attempt, and
// resets the run to pending. It returns ErrRetryConflict on state mismatch and
// ErrAccessRevoked when permission is denied.
func (w Workers[T]) RetryExhausted(ctx context.Context, target ExhaustedAttempt, approveSnapshot func(context.Context, pgx.Tx, T) error) error {
	if !w.Profile.Valid() || w.LockPermission == nil || approveSnapshot == nil || !target.valid() {
		return postgres.ErrTarget
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return err
	}
	return postgres.TransactWithWriteTimeouts(ctx, w.Pool, func(tx pgx.Tx) error {
		row := tx.QueryRow(ctx, lockExhausted, pgx.StrictNamedArgs{
			"kind": exportjob.GenerateArgs{}.Kind(), "queue": w.Profile.Queue,
			"export": target.ExportID, "job": target.JobID, "attempt": target.Attempt,
			"tenant": target.Owner.TenantID, "user": target.Owner.UserID,
		})
		run, err := w.readGeneration(row)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRetryConflict
		}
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

		job, err := client.JobRetryTx(ctx, tx, target.JobID)
		if err != nil {
			return err
		}
		if job.ID != target.JobID || job.State != rivertype.JobStateAvailable || job.MaxAttempts != target.Attempt+1 {
			return ErrRetryConflict
		}
		tag, err := tx.Exec(ctx, `UPDATE app.export_runs SET status='pending', failure_code=NULL, finalized_at=NULL
			WHERE export_id=$1 AND river_job_id=$2`, target.ExportID, target.JobID)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrRetryConflict
		}
		return err
	})
}
