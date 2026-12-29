package exportworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportjob/schema"
	"example.com/backend/internal/platform/jobs"
)

const DefaultBatchSize = 32

type Workers[T any] struct {
	Pool           *pgxpool.Pool
	Profile        exportjob.Profile[T]
	Concurrency    int
	BatchSize      int
	Every          time.Duration
	Snapshot       Snapshot[T]
	LockPermission func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter T) (bool, error)
}

func (w Workers[T]) canGenerate() bool {
	return w.Pool != nil && w.Profile.Valid() && w.Snapshot != nil && w.LockPermission != nil
}

const access = `SELECT has_table_privilege('app.export_runs','SELECT')
 AND (SELECT bool_and(has_column_privilege('app.export_runs',col,'UPDATE'))
 FROM unnest(ARRAY[` + schema.WorkerUpdateColumns + `]) col)`

func (w Workers[T]) Register(r *jobs.Registry) error {
	if r == nil || !w.canGenerate() || w.Concurrency < 0 || w.BatchSize < 0 || (w.Every != 0 && w.Every < time.Second) {
		return jobs.ErrRegistry
	}
	r.Require(func(ctx context.Context) error {
		return jobs.CheckAccess(ctx, w.Pool, access)
	})
	r.RequireDrainReserve(jobs.LocalConfirmationTimeout)
	r.RequireAttemptGuard()
	concurrency := cmp.Or(w.Concurrency, 2)
	jobs.Register(r, w.Profile.Queue, concurrency, river.WorkFunc(w.Generate))
	jobs.Register(r, w.Profile.Queue, concurrency, river.WorkFunc(w.Reconcile))
	w.Maintain(r)
	return nil
}

func (w Workers[T]) Maintain(r *jobs.Registry) {
	jobs.DeclareKind[exportjob.GenerateArgs](r, w.Profile.Queue)
	jobs.DeclareKind[exportjob.ReconcileArgs](r, w.Profile.Queue)
	jobs.RegisterPeriodic[exportjob.ReconcileArgs](r, w.Profile.Queue, cmp.Or(w.Every, 15*time.Second))
}
