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

const publicationReserve = 2 * time.Second

const generationMatch = `j.kind=@kind AND j.queue=@queue AND j.args=jsonb_build_object('export_id',e.export_id)`

func (w Workers[T]) Generate(ctx context.Context, job *river.Job[exportjob.GenerateArgs]) error {
	if !w.canGenerate() || job == nil || job.JobRow == nil {
		return postgres.ErrTarget
	}
	work, stop := postgres.WorkContext(ctx, publicationReserve)
	defer stop()

	var actor exportjob.Actor
	var raw []byte
	var version int64
	err := w.Pool.QueryRow(work, `SELECT e.tenant_id, e.user_id, e.intent_version, e.input
		FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
		WHERE `+generationMatch+`
			AND e.export_id=@export AND e.status='pending'
			AND j.id=@job AND j.state='running' AND j.attempt=@attempt
			AND j.attempted_at=@attempted_at AND j.attempted_by=@attempted_by`, pgx.StrictNamedArgs{
		"kind": job.Args.Kind(), "queue": w.Profile.Queue, "export": job.Args.ExportID,
		"job": job.ID, "attempt": job.Attempt, "attempted_at": job.AttemptedAt, "attempted_by": job.AttemptedBy,
	}).Scan(&actor.TenantID, &actor.UserID, &version, &raw)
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

	publish := func(ctx context.Context, tx pgx.Tx, args exportjob.GenerateArgs) error {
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
				failure_code=NULLIF(@failure,''), finalized_at=ts,
				result_bytes=@data::bytea, size_bytes=octet_length(@data::bytea), snapshot_at=@snapshot,
				expires_at=CASE WHEN @failure='' THEN ts+@ttl::interval END
			FROM decision WHERE export_id=@export AND river_job_id=@job AND status='pending'`, pgx.StrictNamedArgs{
			"failure": result.failure, "data": result.data, "snapshot": result.at, "ttl": ttl,
			"export": args.ExportID, "job": job.ID,
		})
		if err == nil && tag.RowsAffected() != 1 {
			return postgres.ErrTarget
		}
		return err
	}
	confirm := func(ctx context.Context, tx pgx.Tx, args exportjob.GenerateArgs) (bool, error) {
		var confirmed bool
		err := tx.QueryRow(ctx, `SELECT status<>'pending' AND coalesce(failure_code,'')=$3
			FROM app.export_runs WHERE export_id=$1 AND river_job_id=$2`,
			args.ExportID, job.ID, result.failure).Scan(&confirmed)
		return confirmed, err
	}
	return jobs.CompleteLocal(ctx, w.Pool, job, publish, confirm)
}
