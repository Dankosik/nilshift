package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/service/configerr"
)

func ResolveMaxWorkers(configured int) (int, error) {
	const (
		defaultMaxWorkers = 2
		maxWorkersLimit   = 10
	)
	if configured < 0 || configured > maxWorkersLimit {
		return 0, jobs.ErrConfig.Field("MaxWorkers", configerr.OutOfRange)
	}
	return cmp.Or(configured, defaultMaxWorkers), nil
}

func (plan SettlementPlan) Register(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	if maxWorkers < 1 || gateway == nil || !plan.valid() {
		return nil, jobs.ErrRegistry
	}
	if pool == nil {
		return nil, jobs.ErrAccess
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	settle, err := plan.Recorder()
	if err != nil {
		return nil, err
	}
	worker := &Worker{Pool: pool, Gateway: gateway, Recorder: settle}
	r := jobs.NewRegistry()
	r.Require(func(ctx context.Context) error {
		if err := jobs.CheckAccessFor(ctx, pool, "payments_database", "SELECT current_database()='"+paymentstate.Owner+"'"); err != nil {
			return err
		}
		return plan.CheckAccess(ctx, pool)
	})
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.RegisterWorker(r, maxWorkers, worker)
	jobs.RegisterWorker(r, maxWorkers, river.WorkFunc(worker.settlement().reconcile))
	plan.DeclareJobs(r)
	return DeclareJobsAndScheduleReconciliation(r), nil
}

func DeclareJobsAndScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.Declare[payenqueue.Args](r)
	return ScheduleReconciliation(r)
}

func ScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.Periodic[payenqueue.ReconcileArgs](r, time.Minute)
	return r
}
