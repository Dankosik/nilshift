package exportworker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

var ErrRetryConflict = errors.New("export_retry_conflict")

type ExhaustedAttempt struct {
	Owner    exportjob.Actor
	ExportID string
	JobID    int64
	Attempt  int
}

func (w Workers[T]) RetryExhausted(ctx context.Context, target ExhaustedAttempt, approveSnapshot func(context.Context, pgx.Tx, T) error) error {
	if !w.Profile.Valid() || w.LockPermission == nil || approveSnapshot == nil ||
		!strict.ValidUUID(target.Owner.TenantID) || !strict.ValidUUID(target.Owner.UserID) ||
		!strict.ValidUUID(target.ExportID) || target.JobID <= 0 || target.Attempt <= 0 {
		return postgres.ErrTarget
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return err
	}
	return postgres.TransactWithWriteTimeouts(ctx, w.Pool, func(tx pgx.Tx) error {
		var version int64
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT e.intent_version,e.input
			FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
			WHERE `+matches+` AND e.export_id=$3 AND e.tenant_id=$4 AND e.user_id=$5
			AND e.status='failed' AND e.failure_code='attempts_exhausted'
			AND j.id=$6 AND j.state='discarded' AND j.attempt=$7 AND j.attempt=j.max_attempts
			FOR UPDATE OF e,j`, exportjob.GenerateArgs{}.Kind(), w.Profile.Queue,
			target.ExportID, target.Owner.TenantID, target.Owner.UserID, target.JobID, target.Attempt).Scan(&version, &raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRetryConflict
		}
		if err != nil {
			return err
		}
		filter, _, err := w.Profile.Restore(version, raw)
		if err != nil {
			return err
		}
		allowed, err := w.LockPermission(ctx, tx, target.Owner, filter)
		if err != nil {
			return err
		}
		if !allowed {
			return ErrAccessRevoked
		}
		if err := approveSnapshot(ctx, tx, filter); err != nil {
			return err
		}
		job, err := client.JobRetryTx(ctx, tx, target.JobID)
		if err != nil {
			return err
		}
		if job.ID != target.JobID || job.State != rivertype.JobStateAvailable || job.MaxAttempts != target.Attempt+1 {
			return ErrRetryConflict
		}
		tag, err := tx.Exec(ctx, `UPDATE app.export_runs SET status='pending',failure_code=NULL,finalized_at=NULL
			WHERE export_id=$1 AND river_job_id=$2`, target.ExportID, target.JobID)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrRetryConflict
		}
		return err
	})
}
