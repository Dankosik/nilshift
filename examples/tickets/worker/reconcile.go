package worker

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/postgres"
)

const BatchSize = 32

type Reconcile struct {
	river.WorkerDefaults[export.ReconcileArgs]
	Pool *pgxpool.Pool
}

const matches = `j.kind=$1 AND j.queue=$2 AND j.args=jsonb_build_object('export_id',e.export_id)`
const stopped = `(` + matches + ` AND j.state IN ('available','running','scheduled','retryable')) IS NOT TRUE`

const failStopped = `WITH candidates AS (
	SELECT e.export_id,e.river_job_id,j.id IS NULL AS missing
	FROM app.ticket_exports e LEFT JOIN app.river_job j ON j.id=e.river_job_id
	WHERE e.status='pending' AND (e.lease_until IS NULL OR e.lease_until<=statement_timestamp())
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
UPDATE app.ticket_exports e
SET status='failed', finalized_at=clock_timestamp(), lease_until=NULL, failure_code=f.reason
FROM failures f WHERE e.export_id=f.export_id`

func (w *Reconcile) Work(ctx context.Context, _ *river.Job[export.ReconcileArgs]) error {
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, failStopped, export.GenerateArgs{}.Kind(), export.Queue, BatchSize); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE app.ticket_exports SET result_bytes=NULL,cleaned_at=clock_timestamp()
			WHERE export_id IN (
				SELECT export_id FROM app.ticket_exports
				WHERE result_bytes IS NOT NULL AND expires_at<=statement_timestamp()
				ORDER BY expires_at,export_id LIMIT $1 FOR UPDATE SKIP LOCKED
			)`, BatchSize)
		return err
	})
}
