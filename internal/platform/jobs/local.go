package jobs

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

// ErrAttempt aliases [enqueue.ErrInactive] and signals that the River job row
// is no longer in the expected state or its attempt metadata no longer matches.
var ErrAttempt = enqueue.ErrInactive

// LocalConfirmationTimeout is the detached transaction timeout used by
// [CompleteLocal] to reconcile whether a [postgres.ErrCommitUnknown] write
// actually committed.
const LocalConfirmationTimeout = 250 * time.Millisecond

// RequireLocalCompletion enables [Registry.RequireAttemptGuard] and reserves
// [LocalConfirmationTimeout] in the shutdown drain budget so local
// transactional completion can guard stale attempts and reconcile uncertain
// commits during drain.
func (r *Registry) RequireLocalCompletion() {
	if r == nil {
		return
	}
	r.RequireAttemptGuard()
	r.RequireDrainReserve(LocalConfirmationTimeout)
}

// RegisterLocal registers a transactional local worker for routed job args T
// backed by [CompleteLocal], automatically calling
// [Registry.RequireLocalCompletion]. Both apply and confirm must be non-nil.
func RegisterLocal[T RoutedArgs](r *Registry, maxWorkers int,
	apply func(context.Context, pgx.Tx, T) error,
	confirm func(context.Context, pgx.Tx, T) (bool, error),
) {
	if r == nil {
		return
	}
	if apply == nil || confirm == nil {
		r.fail("invalid_local_worker")
		return
	}
	r.RequireLocalCompletion()
	var args T
	registerWorkerFactory(r, args.InsertOpts().Queue, maxWorkers, func(pool *pgxpool.Pool) river.Worker[T] {
		return river.WorkFunc(func(ctx context.Context, job *river.Job[T]) error {
			return CompleteLocal(ctx, pool, job, apply, confirm)
		})
	})
}

// LockAttempt acquires a FOR UPDATE lock on the app.river_job row matching
// job's ID, kind, queue, attempt, attempted_at, encoded args, and expected
// state. It returns [ErrRegistry] if tx is nil and [ErrAttempt] if job is
// incomplete or no matching row exists (for example, when the attempt was
// rescued or superseded).
func LockAttempt(ctx context.Context, tx pgx.Tx, job *rivertype.JobRow, state rivertype.JobState) error {
	if tx == nil {
		return ErrRegistry
	}
	if job == nil || job.AttemptedAt == nil {
		return ErrAttempt
	}
	var id int64
	err := tx.QueryRow(ctx, `SELECT id FROM app.river_job
		WHERE id=$1 AND kind=$2 AND queue=$3 AND attempt=$4 AND attempted_at=$5
			AND state=$6 AND args=$7::jsonb FOR UPDATE`,
		job.ID, job.Kind, job.Queue, job.Attempt, job.AttemptedAt, state, job.EncodedArgs).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrAttempt
	}
	return err
}

// CompleteLocal atomically locks the running job row via [LockAttempt],
// executes apply(ctx, tx, job.Args), and marks the job completed in the same
// transaction via [enqueue.CompleteTx]. If commit returns
// [postgres.ErrCommitUnknown], CompleteLocal reconciles under a detached
// [LocalConfirmationTimeout] transaction by locking the row in completed state
// and checking confirm; it returns nil only if both confirm the original
// transaction committed, otherwise it returns the original uncertain-commit
// error.
func CompleteLocal[T river.JobArgs](ctx context.Context, pool *pgxpool.Pool, job *river.Job[T],
	apply func(context.Context, pgx.Tx, T) error,
	confirm func(context.Context, pgx.Tx, T) (bool, error),
) error {
	if pool == nil || apply == nil || confirm == nil {
		return ErrRegistry
	}
	if !validRunningJob(job) {
		return ErrAttempt
	}
	err := postgres.TransactWithWriteTimeouts(ctx, pool, func(tx pgx.Tx) error {
		if err := LockAttempt(ctx, tx, job.JobRow, rivertype.JobStateRunning); err != nil {
			return err
		}
		if err := apply(ctx, tx, job.Args); err != nil {
			return err
		}
		return enqueue.CompleteTx(ctx, tx, job)
	})
	if !errors.Is(err, postgres.ErrCommitUnknown) {
		return err
	}
	if !confirmLocal(ctx, pool, job, confirm) {
		return err
	}
	return nil
}

func validRunningJob[T river.JobArgs](job *river.Job[T]) bool {
	if job == nil || job.JobRow == nil || job.AttemptedAt == nil || job.State != rivertype.JobStateRunning {
		return false
	}
	return job.Kind == job.Args.Kind() || slices.Contains(aliasesFor(job.Args), job.Kind)
}

func confirmLocal[T river.JobArgs](ctx context.Context, pool *pgxpool.Pool, job *river.Job[T], confirm func(context.Context, pgx.Tx, T) (bool, error)) bool {
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), LocalConfirmationTimeout)
	defer cancel()
	var confirmed bool
	readErr := postgres.Transact(proof, pool, func(tx pgx.Tx) error {
		if err := LockAttempt(proof, tx, job.JobRow, rivertype.JobStateCompleted); err != nil {
			return err
		}
		var err error
		confirmed, err = confirm(proof, tx, job.Args)
		return err
	})
	return readErr == nil && confirmed
}
