package mailworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/service/configerr"
)

const startupAccessTimeout = 5 * time.Second

func ResolveWorkerCount(configured int) (int, error) {
	if configured < 0 || configured > river.QueueNumWorkersMax {
		return 0, jobs.ErrConfig.Field("MaxWorkers", configerr.OutOfRange)
	}
	return cmp.Or(configured, 2), nil
}

func Run(ctx context.Context, w *Worker, maxWorkers int, checkSource func(context.Context, *pgxpool.Pool) error,
	register func(context.Context, *jobs.Registry, int) error,
) error {
	count, err := ResolveWorkerCount(maxWorkers)
	if err != nil {
		return err
	}
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, startupAccessTimeout)
	if checkSource != nil {
		err = checkSource(startup, w.Pool)
	}
	if err == nil {
		err = CheckAccess(startup, w.Pool)
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(DefaultSoftStop, DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, count, w)
	if err == nil && register != nil {
		err = register(startup, r, count)
	}
	err = cmp.Or(startup.Err(), err)
	cancel()
	if err != nil {
		return err
	}
	stop, err := ObserveQuotaBacklog(w.readQuotaBacklog)
	if err != nil {
		return err
	}
	defer stop()
	return jobs.Run(ctx, w.Pool, r)
}
