package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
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

type Profile struct {
	Provider                  Gateway
	Settlement                SettlementPlan
	AfterSettlementRecordedTx func(context.Context, pgx.Tx, Outcome) error
}

func LocalWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	return Register(ctx, pool, maxWorkers, Profile{Provider: gateway})
}

func EventsWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway, publication Publication) (*jobs.Registry, error) {
	return Register(ctx, pool, maxWorkers, Profile{Provider: gateway, Settlement: EventsSettlement(publication)})
}

func Register(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, p Profile) (*jobs.Registry, error) {
	if maxWorkers < 1 || p.Provider == nil {
		return nil, jobs.ErrRegistry
	}
	if pool == nil {
		return nil, jobs.ErrAccess
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	settle, err := p.Settlement.Recorder()
	if err != nil {
		return nil, err
	}
	settle.after = p.AfterSettlementRecordedTx
	worker := &Worker{Pool: pool, Gateway: p.Provider, Recorder: settle}
	r := jobs.NewRegistry()
	r.CheckAccess = func(ctx context.Context) error {
		if err := jobs.CheckAccessFor(ctx, pool, "payments_database", "SELECT current_database()='"+paymentstate.Owner+"'"); err != nil {
			return err
		}
		return p.Settlement.CheckAccess(ctx, pool)
	}
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(worker.settlement().reconcile))
	p.Settlement.DeclareJobs(r)
	return DeclareJobsAndScheduleReconciliation(r), nil
}

func DeclareJobsAndScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.DeclareKind[payenqueue.Args](r, payenqueue.Queue)
	return ScheduleReconciliation(r)
}

func ScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.DeclareKind[payenqueue.ReconcileArgs](r, payenqueue.Queue)
	jobs.RegisterPeriodic[payenqueue.ReconcileArgs](r, payenqueue.Queue, time.Minute)
	return r
}
