// Package exportworker runs River workers that generate bounded export
// snapshots, reconcile stopped or expired runs, and retry exhausted attempts.
package exportworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/exports/internal/schema"
	"example.com/backend/internal/platform/jobs"
)

// DefaultBatchSize is the maximum number of runs failed or cleaned per
// reconciliation transaction when Workers.BatchSize is zero.
const DefaultBatchSize = 32

// Workers configures River export generation, periodic reconciliation, and
// manual retry of exhausted runs for filter type T.
type Workers[T any] struct {
	Pool    *pgxpool.Pool
	Profile exportjob.Profile[T]
	// Concurrency sets per-worker River concurrency; zero defaults to 2.
	Concurrency int
	// BatchSize limits runs updated per reconciliation pass; zero uses DefaultBatchSize.
	BatchSize int
	// Every sets the reconciliation period (minimum 1s); zero defaults to 15s.
	Every time.Duration
	// Snapshot produces bounded export bytes and the snapshot timestamp.
	Snapshot Snapshot[T]
	// LockPermission rechecks and locks caller rights inside the publish or retry transaction.
	LockPermission func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, filter T) (bool, error)
}

func (w Workers[T]) canGenerate() bool {
	return w.Pool != nil && w.Profile.Valid() && w.Snapshot != nil && w.LockPermission != nil
}

const access = `SELECT has_table_privilege('app.export_runs','SELECT')
 AND (SELECT bool_and(has_column_privilege('app.export_runs',col,'UPDATE'))
 FROM unnest(ARRAY[` + schema.WorkerUpdateColumns + `]) col)`

// Register validates w, adds access checks and local-completion requirements
// to r, registers Generate and Reconcile workers, and schedules periodic
// reconciliation.
func (w Workers[T]) Register(r *jobs.Registry) error {
	if r == nil || !w.canGenerate() || w.Concurrency < 0 || w.BatchSize < 0 || (w.Every != 0 && w.Every < time.Second) {
		return jobs.ErrRegistry
	}
	r.Require(func(ctx context.Context) error {
		return jobs.CheckAccess(ctx, w.Pool, access)
	})
	r.RequireLocalCompletion()
	concurrency := cmp.Or(w.Concurrency, 2)
	jobs.Register(r, w.Profile.Queue, concurrency, river.WorkFunc(w.Generate))
	jobs.Register(r, w.Profile.Queue, concurrency, river.WorkFunc(w.Reconcile))
	w.Maintain(r)
	return nil
}

// Maintain declares export job kinds and schedules periodic reconciliation on r
// without registering workers, for scheduler-only hosts.
func (w Workers[T]) Maintain(r *jobs.Registry) {
	jobs.DeclareKind[exportjob.GenerateArgs](r, w.Profile.Queue)
	jobs.DeclareKind[exportjob.ReconcileArgs](r, w.Profile.Queue)
	jobs.RegisterPeriodic[exportjob.ReconcileArgs](r, w.Profile.Queue, cmp.Or(w.Every, 15*time.Second))
}
