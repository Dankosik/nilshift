package exportworker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

const generationArgsMatch = `j.args=jsonb_build_object('export_id',e.export_id)`

func (w Workers[T]) Generate(ctx context.Context, job *river.Job[exportjob.GenerateArgs]) error {
	if w.Pool == nil || !w.Profile.Valid() || w.Snapshot == nil || w.LockPermission == nil || job == nil || job.JobRow == nil {
		return postgres.ErrTarget
	}
	work, stop := postgres.WorkContext(ctx, 2*time.Second)
	defer stop()
	var actor exportjob.Actor
	var raw []byte
	var version int64
	err := w.Pool.QueryRow(work, `SELECT e.tenant_id,e.user_id,e.intent_version,e.input
		FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
		WHERE e.export_id=$1 AND j.id=$2 AND e.status='pending'
		AND j.kind=$3 AND j.queue=$4 AND `+generationArgsMatch+`
		AND j.state='running' AND j.attempt=$5 AND j.attempted_at=$6 AND j.attempted_by=$7`,
		job.Args.ExportID, job.ID, job.Args.Kind(), w.Profile.Queue,
		job.Attempt, job.AttemptedAt, job.AttemptedBy).Scan(&actor.TenantID, &actor.UserID, &version, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	filter, ttl, err := w.Profile.Restore(version, raw)
	if err != nil {
		return err
	}
	result, err := capture(work, w.Profile.MaxResultBytes, w.Snapshot, actor, filter)
	if err != nil {
		return err
	}
	return jobs.CompleteLocal(ctx, w.Pool, job, func(ctx context.Context, tx pgx.Tx, args exportjob.GenerateArgs) error {
		allowed, err := w.LockPermission(ctx, tx, actor, filter)
		if err != nil {
			return err
		}
		if !allowed {
			result = outcome{failure: accessRevokedCode}
		}
		tag, err := tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS ts)
			UPDATE app.export_runs SET
				status=CASE WHEN @failure::text='' THEN 'succeeded' ELSE 'failed' END,
				failure_code=NULLIF(@failure,''),finalized_at=ts,
				result_bytes=@data::bytea,size_bytes=octet_length(@data::bytea),snapshot_at=@snapshot,
				expires_at=CASE WHEN @failure='' THEN ts+@ttl::interval END
			FROM decision WHERE export_id=@id AND river_job_id=@job AND status='pending'`, pgx.StrictNamedArgs{
			"failure": result.failure, "data": result.data, "snapshot": result.at, "ttl": ttl,
			"id": args.ExportID, "job": job.ID,
		})
		if err == nil && tag.RowsAffected() != 1 {
			return postgres.ErrTarget
		}
		return err
	}, func(ctx context.Context, tx pgx.Tx, args exportjob.GenerateArgs) (bool, error) {
		var confirmed bool
		err := tx.QueryRow(ctx, `SELECT status<>'pending' AND coalesce(failure_code,'')=$3
			FROM app.export_runs WHERE export_id=$1 AND river_job_id=$2`,
			args.ExportID, job.ID, result.failure).Scan(&confirmed)
		return confirmed, err
	})
}
