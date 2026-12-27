package exportworker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportjob/schema"
	"example.com/backend/internal/platform/jobs"
)

type Workers[T any] struct {
	Pool           *pgxpool.Pool
	Profile        exportjob.Profile[T]
	Concurrency    int
	BatchSize      int
	Every          time.Duration
	Snapshot       Snapshot[T]
	LockPermission func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter T) (bool, error)
}

const access = `SELECT has_table_privilege('app.export_runs','SELECT')
 AND (SELECT bool_and(has_column_privilege('app.export_runs',col,'UPDATE'))
 FROM unnest(ARRAY[` + schema.WorkerUpdateColumns + `]) col)`

func (w Workers[T]) Register(ctx context.Context, r *jobs.Registry) error {
	if r == nil || w.Pool == nil || !w.Profile.Valid() || w.Snapshot == nil || w.LockPermission == nil || w.Concurrency < 1 || w.BatchSize < 1 || w.Every < time.Second {
		return jobs.ErrRegistry
	}
	if err := jobs.CheckAccess(ctx, w.Pool, access); err != nil {
		return err
	}
	r.SetStopBudget(jobs.DefaultJobTimeout+time.Second, jobs.DefaultJobTimeout+3*time.Second)
	jobs.Register(r, w.Profile.Queue, w.Concurrency, river.WorkFunc(w.Generate))
	jobs.Register(r, w.Profile.Queue, w.Concurrency, river.WorkFunc(w.Reconcile))
	jobs.RegisterPeriodic[exportjob.ReconcileArgs](r, w.Profile.Queue, w.Every)
	return nil
}

func Maintain(r *jobs.Registry, queue string, every time.Duration) {
	jobs.DeclareKind[exportjob.GenerateArgs](r, queue)
	jobs.DeclareKind[exportjob.ReconcileArgs](r, queue)
	jobs.RegisterPeriodic[exportjob.ReconcileArgs](r, queue, every)
}
