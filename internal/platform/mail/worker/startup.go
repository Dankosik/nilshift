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

func Run(ctx context.Context, w *Worker, maxWorkers int, runner jobs.Runner) error {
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
	if checkSource := runner.CheckAccess; checkSource != nil {
		ctx = worker.WithStartupTimeout(ctx, worker.StartupTimeout)
		startup, cancel := worker.StartupContext(ctx)
		err := checkSource(startup)
		err = cmp.Or(startup.Err(), err)
		cancel()
		if err != nil {
			return err
		}
		ready := runner.Ready
		runner.Ready = func(probe context.Context) bool {
			return checkSource(probe) == nil && (ready == nil || ready(probe))
		}
	}
	runner.CheckAccess = func(check context.Context) error { return CheckAccess(check, w.Pool) }
	stop, err := ObserveQuotaBacklog(w.readQuotaBacklog)
	if err != nil {
		return err
	}
	defer stop()
	r := jobs.NewRegistry()
	r.SetStopBudget(DefaultSoftStop, DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, count, w)
	return runner.Run(ctx, w.Pool, r)
}
