package exportworker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/jobs"
)

type Config[T any] struct {
	Profile        exportjob.Profile[T]
	Concurrency    int
	BatchSize      int
	Every          time.Duration
	Snapshot       Snapshot[T]
	LockPermission func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter T) (bool, error)
}

type Workers[A exportjob.GenerateJobArgs, R river.JobArgs, T any] struct {
	Config[T]
	Pool *pgxpool.Pool
}

func Register[T any](ctx context.Context, pool *pgxpool.Pool, r *jobs.Registry, c Config[T]) error {
	w := Workers[exportjob.GenerateArgs, exportjob.ReconcileArgs, T]{Config: c, Pool: pool}
	return w.Register(ctx, r)
}

const access = `SELECT has_table_privilege('app.export_runs','SELECT')
 AND (SELECT bool_and(has_column_privilege('app.export_runs',col,'UPDATE'))
 FROM unnest(ARRAY['generation','lease_until','status','snapshot_at','finalized_at',
 'expires_at','result_bytes','size_bytes','cleaned_at','failure_code']) col)`

func (w Workers[A, R, T]) Register(ctx context.Context, r *jobs.Registry) error {
	if r == nil || w.Pool == nil || !w.Profile.Valid() || w.Snapshot == nil || w.LockPermission == nil || w.Concurrency < 1 || w.BatchSize < 1 || w.Every < time.Second {
		return jobs.ErrRegistry
	}
	if err := jobs.CheckAccess(ctx, w.Pool, access); err != nil {
		return err
	}
	r.SetStopBudget(jobs.DefaultJobTimeout+time.Second, jobs.DefaultJobTimeout+3*time.Second)
	jobs.Register(r, w.Profile.Queue, w.Concurrency, river.WorkFunc(w.Generate))
	jobs.Register(r, w.Profile.Queue, w.Concurrency, river.WorkFunc(w.Reconcile))
	jobs.RegisterPeriodic[R](r, w.Profile.Queue, w.Every)
	return nil
}

func Maintain(r *jobs.Registry, queue string, every time.Duration) {
	jobs.DeclareKind[exportjob.GenerateArgs](r, queue)
	jobs.DeclareKind[exportjob.ReconcileArgs](r, queue)
	jobs.RegisterPeriodic[exportjob.ReconcileArgs](r, queue, every)
}
