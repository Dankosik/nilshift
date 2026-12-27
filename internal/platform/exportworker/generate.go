package exportworker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

type attempt[T any] struct {
	exportID          string
	actor             exportjob.Actor
	jobID, generation int64
	filter            T
	resultTTL         time.Duration
}

func (w Workers[A, R, T]) Generate(ctx context.Context, job *river.Job[A]) error {
	work, stop := postgres.WorkContext(ctx, 2*time.Second)
	defer stop()
	a, err := w.claim(work, job)
	if err != nil {
		return w.resolve(ctx, a, "claim", err)
	}
	if a.generation == 0 {
		return nil
	}
	result, err := capture(work, w.Profile.MaxResultBytes, w.Snapshot, a.actor, a.filter)
	if err != nil {
		return err
	}
	err = postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		return w.publish(ctx, tx, a, result)
	})
	if errors.Is(err, errSuperseded) || errors.Is(err, errLeaseExpired) {
		slog.WarnContext(ctx, "export publication rejected", "reason", err.Error(), "job_id", a.jobID, "generation", a.generation)
		if errors.Is(err, errSuperseded) {
			return nil
		}
	}
	return w.resolve(ctx, a, "publish", err)
}

const generationArgsMatch = `j.args=jsonb_build_object('export_id',e.export_id)`

func (w Workers[A, R, T]) claim(ctx context.Context, job *river.Job[A]) (attempt[T], error) {
	a := attempt[T]{exportID: exportjob.GenerateArgs(job.Args).ExportID, jobID: job.ID}
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		var raw []byte
		var version int64
		err := tx.QueryRow(ctx, `SELECT tenant_id,user_id,intent_version,input FROM app.export_runs
		WHERE export_id=$1 AND river_job_id=$2 AND status='pending' FOR UPDATE`, a.exportID, a.jobID).
			Scan(&a.actor.TenantID, &a.actor.UserID, &version, &raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		a.filter, a.resultTTL, err = w.Profile.Restore(version, raw)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `UPDATE app.export_runs e
		SET generation=generation+1,lease_until=clock_timestamp()+@lease::interval
		WHERE e.export_id=@id AND EXISTS (
			SELECT FROM app.river_job j WHERE j.id=e.river_job_id
				AND j.kind=@kind AND j.queue=@queue AND `+generationArgsMatch+`
				AND j.state='running' AND j.attempt=@attempt AND j.attempted_at=@at AND j.attempted_by=@by
			FOR UPDATE)
		RETURNING generation`, pgx.StrictNamedArgs{
			"id": a.exportID, "lease": jobs.DefaultJobTimeout, "kind": job.Args.Kind(), "queue": w.Profile.Queue,
			"attempt": job.Attempt, "at": job.AttemptedAt, "by": job.AttemptedBy,
		}).Scan(&a.generation)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	return a, err
}

var (
	errLeaseExpired = errors.New("lease_expired")
	errSuperseded   = errors.New("superseded")
)

func (w Workers[A, R, T]) publish(ctx context.Context, tx pgx.Tx, a attempt[T], result outcome) error {
	var current bool
	if err := tx.QueryRow(ctx, `SELECT status='pending' AND generation=$3 FROM app.export_runs
		WHERE export_id=$1 AND river_job_id=$2 FOR UPDATE`, a.exportID, a.jobID, a.generation).Scan(&current); err != nil {
		return err
	}
	if !current {
		return errSuperseded
	}
	allowed, err := w.LockPermission(ctx, tx, a.actor, a.filter)
	if err != nil {
		return err
	}
	if !allowed {
		result = outcome{failure: accessRevokedCode}
	}
	tag, err := tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS ts)
		UPDATE app.export_runs SET
			status=CASE WHEN @failure::text='' THEN 'succeeded' ELSE 'failed' END,
			failure_code=NULLIF(@failure,''),lease_until=NULL,finalized_at=ts,
			result_bytes=@data::bytea,size_bytes=octet_length(@data::bytea),snapshot_at=@snapshot,
			expires_at=CASE WHEN @failure='' THEN ts+@ttl::interval END
		FROM decision WHERE export_id=@id AND river_job_id=@job AND generation=@generation
			AND status='pending' AND lease_until>ts`, pgx.StrictNamedArgs{
		"failure": result.failure, "data": result.data, "snapshot": result.at, "ttl": a.resultTTL,
		"id": a.exportID, "job": a.jobID, "generation": a.generation,
	})
	if err == nil && tag.RowsAffected() != 1 {
		return errLeaseExpired
	}
	return err
}

func (w Workers[A, R, T]) resolve(ctx context.Context, a attempt[T], phase string, err error) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		slog.WarnContext(ctx, "export commit unconfirmed", "reason", "job_commit_unknown", "phase", phase, "job_id", a.jobID, "generation", a.generation)
	} else if !errors.Is(err, errLeaseExpired) {
		return err
	}
	read, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	var pending bool
	if readErr := w.Pool.QueryRow(read, `SELECT status='pending' AND generation <= $3 FROM app.export_runs
		WHERE export_id=$1 AND river_job_id=$2 FOR UPDATE`, a.exportID, a.jobID, a.generation).Scan(&pending); readErr != nil {
		return errors.Join(err, readErr)
	}
	if pending {
		return err
	}
	return nil
}
