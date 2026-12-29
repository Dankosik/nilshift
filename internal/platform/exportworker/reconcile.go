package exportworker

import (
	"cmp"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

const (
	matches = `j.kind=$1 AND j.queue=$2 AND ` + generationArgsMatch
	stopped = `(` + matches + ` AND j.state IN (` + enqueue.RunnableStatesSQL + `)) IS NOT TRUE`
)

const failStopped = `WITH candidates AS (
	SELECT e.export_id,e.river_job_id,j.id IS NULL AS missing
	FROM app.export_runs e LEFT JOIN app.river_job j ON j.id=e.river_job_id
	WHERE e.status='pending'
		AND ` + stopped + `
	ORDER BY e.created_at,e.export_id FOR UPDATE OF e SKIP LOCKED
), failures AS (
	SELECT e.export_id,CASE WHEN ` + matches + ` AND j.state='discarded' AND j.attempt>=j.max_attempts
		THEN 'attempts_exhausted' ELSE 'execution_lost' END AS reason
	FROM candidates e LEFT JOIN LATERAL (
		SELECT id,kind,queue,args,state,attempt,max_attempts
		FROM app.river_job WHERE id=e.river_job_id FOR SHARE SKIP LOCKED
	) j ON true
	WHERE (e.missing OR j.id IS NOT NULL) AND ` + stopped + `
	LIMIT $3
)
UPDATE app.export_runs e
SET status='failed', finalized_at=clock_timestamp(), failure_code=f.reason
FROM failures f WHERE e.export_id=f.export_id`

func (w Workers[T]) Reconcile(ctx context.Context, _ *river.Job[exportjob.ReconcileArgs]) error {
	if w.Pool == nil || !w.Profile.Valid() || w.BatchSize < 0 {
		return postgres.ErrTarget
	}
	batchSize := cmp.Or(w.BatchSize, DefaultBatchSize)
	var args exportjob.GenerateArgs
	reconcile := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, failStopped, args.Kind(), w.Profile.Queue, batchSize)
		return err
	})
	if err := ctx.Err(); err != nil {
		return cmp.Or(reconcile, err)
	}
	cleanup := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.export_runs SET result_bytes=NULL,cleaned_at=clock_timestamp()
			WHERE export_id IN (
				SELECT export_id FROM app.export_runs
				WHERE result_bytes IS NOT NULL AND expires_at<=statement_timestamp()
				ORDER BY expires_at,export_id LIMIT $1 FOR UPDATE SKIP LOCKED
			)`, batchSize)
		return err
	})

	if reconcile == nil {
		return cleanup
	}
	if cleanup == nil {
		return reconcile
	}
	return errors.Join(reconcile, cleanup)
}
