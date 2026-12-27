package mailworker

import (
	"cmp"
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

func ResolveWorkerCount(configured int) (int, error) {
	if configured < 0 || configured > river.QueueNumWorkersMax {
		return 0, jobs.ErrConfig.Field("MaxWorkers", configerr.OutOfRange)
	}
	return cmp.Or(configured, 2), nil
}

func Run(ctx context.Context, w *Worker, maxWorkers int, checkSource func(context.Context, *pgxpool.Pool) error, register func(context.Context, *jobs.Registry, int) error) error {
	if w == nil {
		return jobs.ErrRegistry
	}
	return jobs.RunWithPool(ctx, w.Pool, func(startup context.Context, life *proc.Scope) (*jobs.Registry, error) {
		return assemble(startup, w, maxWorkers, life, checkSource, register)
	})
}

func Assemble(ctx context.Context, w *Worker, maxWorkers int, life *proc.Scope, register func(context.Context, *jobs.Registry, int) error) (*jobs.Registry, error) {
	return assemble(ctx, w, maxWorkers, life, nil, register)
}

func assemble(ctx context.Context, w *Worker, maxWorkers int, life *proc.Scope, checkSource func(context.Context, *pgxpool.Pool) error, register func(context.Context, *jobs.Registry, int) error) (*jobs.Registry, error) {
	count, err := ResolveWorkerCount(maxWorkers)
	if err != nil {
		return nil, err
	}
	if err := w.ValidateWorker(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if checkSource != nil {
		if err := checkSource(ctx, w.Pool); err != nil {
			return nil, err
		}
	}
	if err := CheckAccess(ctx, w.Pool); err != nil {
		return nil, err
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(DefaultSoftStop, DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, count, w)
	if register != nil {
		if err := register(ctx, r, count); err != nil {
			return nil, err
		}
	}
	stop, err := ObserveQuotaBacklog(w.readQuotaBacklog)
	if err != nil {
		return nil, err
	}
	if err := life.OnClose(func(context.Context) error { stop(); return nil }); err != nil {
		stop()
		return nil, err
	}
	return r, nil
}
