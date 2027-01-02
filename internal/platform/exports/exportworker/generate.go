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

const (
	publicationReserve = 2 * time.Second

	generationMatchSQL = `j.kind = @kind AND j.queue = @queue AND j.args = jsonb_build_object('export_id', e.export_id)`

	generationInputSQL = `SELECT e.tenant_id, e.user_id, e.intent_version, e.input
		FROM app.export_runs AS e
		JOIN app.river_job AS j ON j.id = e.river_job_id
		WHERE ` + generationMatchSQL + `
			AND e.export_id = @export AND j.id = @job AND j.attempt = @attempt`

	runningGenerationSQL = generationInputSQL + `
			AND e.status = '` + exportjob.StatePending + `' AND j.state = 'running'
			AND j.attempted_at = @attempted_at AND j.attempted_by = @attempted_by`

	publishOutcomeSQL = `WITH decision AS (SELECT clock_timestamp() AS ts)
		UPDATE app.export_runs SET
			status = CASE WHEN @failure::text = '' THEN '` + exportjob.StateSucceeded + `' ELSE '` + exportjob.StateFailed + `' END,
			failure_code = NULLIF(@failure, ''),
			finalized_at = ts,
			result_bytes = @data::bytea,
			size_bytes = octet_length(@data::bytea),
			snapshot_at = @snapshot,
			expires_at = CASE WHEN @failure = '' THEN ts + @ttl::interval END
		FROM decision
		WHERE export_id = @export AND river_job_id = @job AND status = '` + exportjob.StatePending + `'`

	confirmOutcomeSQL = `SELECT status <> '` + exportjob.StatePending + `' AND coalesce(failure_code, '') = $3
		FROM app.export_runs
		WHERE export_id = $1 AND river_job_id = $2`
)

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

func (w Workers[T]) loadRunningGeneration(ctx context.Context, job *river.Job[exportjob.GenerateArgs]) (generation[T], bool, error) {
	row := w.Pool.QueryRow(ctx, runningGenerationSQL, pgx.StrictNamedArgs{
		"kind":         job.Args.Kind(),
		"queue":        w.Profile.Queue,
		"export":       job.Args.ExportID,
		"job":          job.ID,
		"attempt":      job.Attempt,
		"attempted_at": job.AttemptedAt,
		"attempted_by": job.AttemptedBy,
	})
	run, err := w.readGeneration(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return generation[T]{}, false, nil
	}
	if err != nil {
		return generation[T]{}, false, err
	}
	return run, true, nil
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

	run, found, err := w.loadRunningGeneration(work, job)
	if err != nil || !found {
		return err
	}
	captured, err := run.capture(work, w.Snapshot, w.Profile.MaxResultBytes)
	if err != nil {
		return err
	}

	pub := publication[T]{
		workers: w,
		run:     run,
		jobID:   job.ID,
		result:  captured,
	}
	return jobs.CompleteLocal(ctx, w.Pool, job, pub.apply, pub.confirm)
}

type publication[T any] struct {
	workers Workers[T]
	run     generation[T]
	jobID   int64
	result  outcome
}

func (p *publication[T]) apply(ctx context.Context, tx pgx.Tx, args exportjob.GenerateArgs) error {
	allowed, err := p.workers.LockPermission(ctx, tx, p.run.owner, p.run.filter)
	if err != nil {
		return err
	}
	if !allowed {
		p.result = outcome{failureCode: exportjob.FailureAccessRevoked}
	}
	return p.result.publish(ctx, tx, args.ExportID, p.jobID, p.run.ttl)
}

func (p *publication[T]) confirm(ctx context.Context, tx pgx.Tx, args exportjob.GenerateArgs) (bool, error) {
	var confirmed bool
	err := tx.QueryRow(ctx, confirmOutcomeSQL, args.ExportID, p.jobID, p.result.failureCode).Scan(&confirmed)
	return confirmed, err
}

func (o outcome) publish(ctx context.Context, tx pgx.Tx, exportID string, jobID int64, ttl time.Duration) error {
	tag, err := tx.Exec(ctx, publishOutcomeSQL, pgx.StrictNamedArgs{
		"export":   exportID,
		"job":      jobID,
		"ttl":      ttl,
		"failure":  o.failureCode,
		"data":     o.data,
		"snapshot": o.snapshotAt,
	})
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	return nil
}
