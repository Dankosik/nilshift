package mailworker

import (
	"cmp"
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

const defaultWorkerCount = 2

// ResolveWorkerCount validates configured concurrency against River limits,
// defaulting 0 to 2 workers.
func ResolveWorkerCount(configured int) (int, error) {
	if configured < 0 || configured > river.QueueNumWorkersMax {
		return 0, jobs.ErrConfig.Field("MaxWorkers", configerr.OutOfRange)
	}
	return cmp.Or(configured, defaultWorkerCount), nil
}

// Run assembles and runs w on w.Pool using a default jobs.Runner until ctx is
// canceled.
func Run(ctx context.Context, w *Worker, maxWorkers int, checkSource func(context.Context, *pgxpool.Pool) error, register func(context.Context, *jobs.Registry, int) error) error {
	if w == nil {
		return jobs.ErrRegistry
	}
	return (jobs.Runner{}).RunWithPool(ctx, w.Pool, func(startup context.Context, _ *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		return Assemble(startup, w, maxWorkers, checkSource, register)
	})
}

// Assemble creates a jobs.Registry with w registered and optionally invokes
// register to attach additional workers on the same registry.
func Assemble(ctx context.Context, w *Worker, maxWorkers int, checkSource func(context.Context, *pgxpool.Pool) error, register func(context.Context, *jobs.Registry, int) error) (*jobs.Registry, error) {
	r := jobs.NewRegistry()
	count, err := w.register(r, maxWorkers, checkSource)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if register != nil {
		if err := register(ctx, r, count); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// Register validates w and registers it on r with access checks, attempt
// guarding, and a drain reserve for detached outcome persistence.
func (w *Worker) Register(r *jobs.Registry, maxWorkers int, checkSource func(context.Context, *pgxpool.Pool) error) error {
	_, err := w.register(r, maxWorkers, checkSource)
	return err
}

func (w *Worker) register(r *jobs.Registry, maxWorkers int, checkSource func(context.Context, *pgxpool.Pool) error) (int, error) {
	if r == nil {
		return 0, jobs.ErrRegistry
	}
	if err := w.ValidateWorker(); err != nil {
		return 0, err
	}
	count, err := ResolveWorkerCount(maxWorkers)
	if err != nil {
		return 0, err
	}
	r.Require(func(check context.Context) error {
		if checkSource != nil {
			if err := checkSource(check, w.Pool); err != nil {
				return err
			}
		}
		return CheckAccess(check, w.Pool)
	})
	r.RequireDrainReserve(persistTimeout)
	r.RequireAttemptGuard()
	jobs.RegisterWorker(r, count, w)
	return count, nil
}
