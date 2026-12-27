package mailworker

import (
	"cmp"
	"context"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
)

func ResolveWorkerCount(configured int) (int, error) {
	if configured < 0 || configured > river.QueueNumWorkersMax {
		return 0, jobs.ErrConfig.Field("MaxWorkers", configerr.OutOfRange)
	}
	return cmp.Or(configured, 2), nil
}

func Run(ctx context.Context, w *Worker, maxWorkers int, runner jobs.Runner,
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
	runCtx := worker.WithStartupBudget(ctx, worker.StartupTimeout)
	startup, cancel := worker.StartupContext(runCtx)
	checkDelivery := func(check context.Context) error {
		if runner.CheckAccess != nil {
			if err := runner.CheckAccess(check); err != nil {
				return err
			}
		}
		return CheckAccess(check, w.Pool)
	}
	err = checkDelivery(startup)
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
	return jobs.Runner{
		BeforeIntake: runner.BeforeIntake,
		Ready: func(probe context.Context) bool {
			return checkDelivery(probe) == nil && (runner.Ready == nil || runner.Ready(probe))
		},
	}.Run(runCtx, w.Pool, r)
}
