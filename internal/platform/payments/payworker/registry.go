package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	softStopBudget   = 6 * time.Second
	totalDrainBudget = 8 * time.Second
)

// ApplyStopBudget sets the shared 6s soft-stop and 8s total-drain shutdown
// budgets for payment workers on r so in-flight provider calls and detached
// PersistTimeout writes finish cleanly.
func ApplyStopBudget(r *jobs.Registry) {
	r.SetStopBudget(softStopBudget, totalDrainBudget)
}

// ResolveMaxWorkers validates configured worker concurrency (0..10), defaulting
// 0 to 2 workers.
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

// Register builds a jobs.Registry for the standard payments database with
// access checks, 6s/8s stop budgets, settlement and reconciliation workers,
// and periodic reconciliation scheduling.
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
	ApplyStopBudget(r)
	jobs.RegisterWorker(r, maxWorkers, worker)
	jobs.RegisterWorker(r, maxWorkers, river.WorkFunc(worker.settlement().reconcile))
	plan.DeclareJobs(r)
	return DeclareJobsAndScheduleReconciliation(r), nil
}

// DeclareJobsAndScheduleReconciliation declares payenqueue.Args on r and
// schedules periodic payment reconciliation.
func DeclareJobsAndScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.Declare[payenqueue.Args](r)
	return ScheduleReconciliation(r)
}

// ScheduleReconciliation schedules periodic payenqueue.ReconcileArgs every
// minute on r.
func ScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.Periodic[payenqueue.ReconcileArgs](r, time.Minute)
	return r
}
