package exportworker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

const publicationReserve = 2 * time.Second

const generationMatch = `j.kind=@kind AND j.queue=@queue AND j.args=jsonb_build_object('export_id',e.export_id)`

const generationInput = `SELECT e.tenant_id, e.user_id, e.intent_version, e.input
	FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
	WHERE ` + generationMatch + `
		AND e.export_id=@export AND j.id=@job AND j.attempt=@attempt`

const runningGeneration = generationInput + `
		AND e.status='pending' AND j.state='running'
		AND j.attempted_at=@attempted_at AND j.attempted_by=@attempted_by`

type generation[T any] struct {
	owner  exportjob.Actor
	filter T
	ttl    time.Duration
}

func (w Workers[T]) readGeneration(row pgx.Row) (generation[T], error) {
	var owner exportjob.Actor
	var version int64
	var raw []byte
	if err := row.Scan(&owner.TenantID, &owner.UserID, &version, &raw); err != nil {
		return generation[T]{}, err
	}
	filter, ttl, err := w.Profile.Restore(version, raw)
	if err != nil {
		return generation[T]{}, err
	}
	return generation[T]{owner: owner, filter: filter, ttl: ttl}, nil
}

// Generate executes one River export generation job. It reserves publication
// time from ctx, captures a bounded snapshot, rechecks LockPermission inside
// the local-completion transaction, and publishes either succeeded bytes or a
// terminal failure_code. Missing or non-running jobs complete as a no-op.
func (w Workers[T]) Generate(ctx context.Context, job *river.Job[exportjob.GenerateArgs]) error {
	if !w.canGenerate() || job == nil || job.JobRow == nil {
		return postgres.ErrTarget
	}
	work, stop := postgres.WorkContext(ctx, publicationReserve)
	defer stop()

	row := w.Pool.QueryRow(work, runningGeneration, pgx.StrictNamedArgs{
		"kind": job.Args.Kind(), "queue": w.Profile.Queue,
		"export": job.Args.ExportID, "job": job.ID, "attempt": job.Attempt,
		"attempted_at": job.AttemptedAt, "attempted_by": job.AttemptedBy,
	})
	run, err := w.readGeneration(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	result, err := run.capture(work, w.Snapshot, w.Profile.MaxResultBytes)
	if err != nil {
		return err
	}

	publish := func(ctx context.Context, tx pgx.Tx, args exportjob.GenerateArgs) error {
		allowed, err := w.LockPermission(ctx, tx, run.owner, run.filter)
		if err != nil {
			return err
		}
		if !allowed {
			result = outcome{failure: accessRevokedCode}
		}
		return result.publish(ctx, tx, args.ExportID, job.ID, run.ttl)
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

func (o outcome) publish(ctx context.Context, tx pgx.Tx, exportID string, jobID int64, ttl time.Duration) error {
	tag, err := tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS ts)
		UPDATE app.export_runs SET
			status=CASE WHEN @failure::text='' THEN 'succeeded' ELSE 'failed' END,
			failure_code=NULLIF(@failure,''), finalized_at=ts,
			result_bytes=@data::bytea, size_bytes=octet_length(@data::bytea), snapshot_at=@snapshot,
			expires_at=CASE WHEN @failure='' THEN ts+@ttl::interval END
		FROM decision WHERE export_id=@export AND river_job_id=@job AND status='pending'`, pgx.StrictNamedArgs{
		"export": exportID, "job": jobID, "ttl": ttl,
		"failure": o.failure, "data": o.data, "snapshot": o.at,
	})
	if err == nil && tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	return err
}
