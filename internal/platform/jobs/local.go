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

	"example.com/backend/internal/platform/jobs/attempt"
	"example.com/backend/internal/platform/postgres"
)

var ErrAttempt = attempt.ErrInactive

const LocalConfirmationTimeout = 250 * time.Millisecond

func (r *Registry) RequireLocalCompletion() {
	if r == nil {
		return
	}
	r.RequireAttemptGuard()
	r.RequireDrainReserve(LocalConfirmationTimeout)
}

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

func LockAttempt(ctx context.Context, tx pgx.Tx, job *rivertype.JobRow, state rivertype.JobState) error {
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

func CompleteLocal[T river.JobArgs](ctx context.Context, pool *pgxpool.Pool, job *river.Job[T],
	apply func(context.Context, pgx.Tx, T) error,
	confirm func(context.Context, pgx.Tx, T) (bool, error),
) error {
	if pool == nil || apply == nil || confirm == nil {
		return ErrRegistry
	}
	if job == nil || job.JobRow == nil || job.AttemptedAt == nil || job.State != rivertype.JobStateRunning ||
		job.Kind != job.Args.Kind() && !slices.Contains(aliasesFor(job.Args), job.Kind) {
		return ErrAttempt
	}
	err := postgres.TransactWithWriteTimeouts(ctx, pool, func(tx pgx.Tx) error {
		if err := LockAttempt(ctx, tx, job.JobRow, rivertype.JobStateRunning); err != nil {
			return err
		}
		if err := apply(ctx, tx, job.Args); err != nil {
			return err
		}
		return attempt.CompleteTx(ctx, tx, job)
	})
	if !errors.Is(err, postgres.ErrCommitUnknown) {
		return err
	}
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
	if readErr != nil || !confirmed {
		return err
	}
	return nil
}
