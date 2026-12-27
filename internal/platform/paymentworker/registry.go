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
	AfterSettlementRecordedTx OnSettledTx
	Publication               *Publication
}

func LocalWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	return Register(ctx, pool, maxWorkers, Profile{Provider: gateway})
}

func LocalBridgeWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	return register(ctx, pool, maxWorkers, Profile{Provider: gateway}, true)
}

func EventsWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway, publication Publication) (*jobs.Registry, error) {
	return Register(ctx, pool, maxWorkers, Profile{Provider: gateway, Publication: &publication})
}

func EventsBridgeWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway, publication Publication) (*jobs.Registry, error) {
	return register(ctx, pool, maxWorkers, Profile{Provider: gateway, Publication: &publication}, true)
}

func Register(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, profile Profile) (*jobs.Registry, error) {
	return register(ctx, pool, maxWorkers, profile, false)
}

func register(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, p Profile, bridge bool) (*jobs.Registry, error) {
	if maxWorkers < 1 || p.Provider == nil {
		return nil, jobs.ErrRegistry
	}
	if pool == nil {
		return nil, jobs.ErrAccess
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var plan SettlementPlan
	if publication := p.Publication; publication != nil {
		plan = func() Publication { return *publication }
	}
	settle, err := p.settlement(plan)
	if err != nil {
		return nil, err
	}
	worker := &Worker{Pool: pool, Gateway: p.Provider, OnSettledTx: settle, bridge: bridge}
	r := jobs.NewRegistry()
	r.CheckAccess = func(ctx context.Context) error {
		if err := jobs.CheckAccessFor(ctx, pool, "payments_database", "SELECT current_database()='"+paymentstate.Owner+"'"); err != nil {
			return err
		}
		return plan.CheckAccess(ctx, pool)
	}
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(worker.settlement().reconcile))
	plan.DeclareJobs(r)
	return Complete(r), nil
}

func (p Profile) settlement(plan SettlementPlan) (OnSettledTx, error) {
	record, err := plan.Recorder()
	if err != nil {
		return nil, err
	}
	if p.AfterSettlementRecordedTx == nil {
		return record, nil
	}
	return func(ctx context.Context, tx pgx.Tx, o Outcome) error {
		if err := record(ctx, tx, o); err != nil {
			return err
		}
		return p.AfterSettlementRecordedTx(ctx, tx, o)
	}, nil
}

func Complete(r *jobs.Registry) *jobs.Registry {
	jobs.DeclareKind[payenqueue.Args](r, payenqueue.Queue)
	return ScheduleReconciliation(r)
}

func ScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.DeclareKind[payenqueue.ReconcileArgs](r, payenqueue.Queue)
	jobs.RegisterPeriodic[payenqueue.ReconcileArgs](r, payenqueue.Queue, time.Minute)
	return r
}
