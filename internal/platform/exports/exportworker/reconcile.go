package exportworker

import (
	"cmp"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

const (
	generationStoppedSQL = `(` + generationMatchSQL + ` AND j.state IN (` + enqueue.RunnableStatesSQL + `)) IS NOT TRUE`

	failStoppedRunsSQL = `WITH candidates AS (
		SELECT e.export_id, e.river_job_id, j.id IS NULL AS missing
		FROM app.export_runs AS e
		LEFT JOIN app.river_job AS j ON j.id = e.river_job_id
		WHERE e.status = '` + exportjob.StatePending + `' AND ` + generationStoppedSQL + `
		ORDER BY e.created_at, e.export_id
		FOR UPDATE OF e SKIP LOCKED
	), failures AS (
		SELECT e.export_id, CASE
			WHEN ` + generationMatchSQL + ` AND j.state = 'discarded' AND j.attempt >= j.max_attempts
				THEN '` + exportjob.FailureAttemptsExhausted + `'
			ELSE '` + exportjob.FailureExecutionLost + `'
		END AS reason
		FROM candidates AS e
		LEFT JOIN LATERAL (
			SELECT id, kind, queue, args, state, attempt, max_attempts
			FROM app.river_job
			WHERE id = e.river_job_id
			FOR SHARE SKIP LOCKED
		) AS j ON true
		WHERE (e.missing OR j.id IS NOT NULL) AND ` + generationStoppedSQL + `
		LIMIT @batch
	)
	UPDATE app.export_runs AS e
	SET status = '` + exportjob.StateFailed + `', finalized_at = clock_timestamp(), failure_code = f.reason
	FROM failures AS f
	WHERE e.export_id = f.export_id`

	cleanExpiredRunsSQL = `UPDATE app.export_runs SET result_bytes=NULL, cleaned_at=clock_timestamp()
	WHERE export_id IN (
		SELECT export_id FROM app.export_runs
		WHERE result_bytes IS NOT NULL AND expires_at <= statement_timestamp()
		ORDER BY expires_at, export_id
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	)`
)

// Reconcile marks pending runs whose River jobs are discarded or missing as
// failed (attempts_exhausted or execution_lost) and clears result_bytes on
// expired runs in bounded batches.
func (w Workers[T]) Reconcile(ctx context.Context, _ *river.Job[exportjob.ReconcileArgs]) error {
	if !w.canReconcile() {
		return postgres.ErrTarget
	}
	batchSize := cmp.Or(w.BatchSize, DefaultBatchSize)
	scanErr := w.failStoppedRuns(ctx, batchSize)
	if err := ctx.Err(); err != nil {
		return cmp.Or(scanErr, err)
	}
	cleanupErr := w.cleanExpiredRuns(ctx, batchSize)
	return errors.Join(scanErr, cleanupErr)
}

func (w Workers[T]) failStoppedRuns(ctx context.Context, batchSize int) error {
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, failStoppedRunsSQL, pgx.StrictNamedArgs{
			"kind":  exportjob.GenerateArgs{}.Kind(),
			"queue": w.Profile.Queue,
			"batch": batchSize,
		})
		return err
	})
}

func (w Workers[T]) cleanExpiredRuns(ctx context.Context, batchSize int) error {
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, cleanExpiredRunsSQL, batchSize)
		return err
	})
}
