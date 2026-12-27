package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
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

type Runner struct {
	Registry              *jobs.Registry
	pool                  *pgxpool.Pool
	mode                  string
	checkSettlementAccess func(context.Context, *pgxpool.Pool) error
}

func (r *Runner) Run(ctx context.Context, beforeIntake worker.BeforeIntake) error {
	return jobs.Runner{CheckAccess: r.checkAccess, BeforeIntake: beforeIntake}.Run(ctx, r.pool, r.Registry)
}

func (r *Runner) checkAccess(ctx context.Context) error {
	if err := jobs.CheckAccessFor(ctx, r.pool, "payments_database", "SELECT current_database()='payments'"); err != nil {
		return err
	}
	if err := checkMode(ctx, r.pool, r.mode); err != nil {
		return err
	}
	if err := CheckAccess(ctx, r.pool); err != nil {
		return err
	}
	return r.checkSettlementAccess(ctx, r.pool)
}

func LocalWorker(pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*Runner, error) {
	return localWorker(pool, maxWorkers, gateway, false)
}

func LocalBridgeWorker(pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*Runner, error) {
	return localWorker(pool, maxWorkers, gateway, true)
}

func localWorker(pool *pgxpool.Pool, maxWorkers int, gateway Gateway, bridge bool) (*Runner, error) {
	return registerWorker(pool, maxWorkers, gateway, paymentstate.SettlementLocal, bridge, CheckFactAccess,
		func() (OnSettledTx, error) { return RecordFactTx, nil })
}

type EventPublication struct {
	CheckAccess    func(context.Context, *pgxpool.Pool) error
	NewOnSettledTx func() (OnSettledTx, error)
}

func EventsWorker(pool *pgxpool.Pool, maxWorkers int, gateway Gateway, publication EventPublication) (*Runner, error) {
	return eventsWorker(pool, maxWorkers, gateway, publication, false)
}

func EventsBridgeWorker(pool *pgxpool.Pool, maxWorkers int, gateway Gateway, publication EventPublication) (*Runner, error) {
	return eventsWorker(pool, maxWorkers, gateway, publication, true)
}

func eventsWorker(pool *pgxpool.Pool, maxWorkers int, gateway Gateway, publication EventPublication, bridge bool) (*Runner, error) {
	return registerWorker(pool, maxWorkers, gateway, paymentstate.SettlementEvents, bridge, publication.CheckAccess, publication.NewOnSettledTx)
}

func registerWorker(pool *pgxpool.Pool, maxWorkers int, gateway Gateway, mode string, bridge bool,
	checkSettlementAccess func(context.Context, *pgxpool.Pool) error, settlement func() (OnSettledTx, error),
) (*Runner, error) {
	if maxWorkers < 1 || gateway == nil || settlement == nil || checkSettlementAccess == nil {
		return nil, jobs.ErrRegistry
	}
	if pool == nil {
		return nil, jobs.ErrAccess
	}
	onSettled, err := settlement()
	if err != nil {
		return nil, err
	}
	w := &Worker{Pool: pool, Gateway: gateway, OnSettledTx: onSettled, bridge: bridge}
	if err := w.ValidateWorker(); err != nil {
		return nil, err
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, w)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(w.settlement().reconcile))
	RegisterReconciliationSchedule(r)
	return &Runner{Registry: r, pool: pool, mode: mode, checkSettlementAccess: checkSettlementAccess}, nil
}

func RegisterMaintenance(r *jobs.Registry) {
	jobs.RegisterMaintenance[payenqueue.Args](r)
	jobs.RegisterMaintenance[payenqueue.ReconcileArgs](r)
	RegisterReconciliationSchedule(r)
}

func RegisterStripeMaintenance(r *jobs.Registry) {
	jobs.RegisterMaintenance[payenqueue.StripeArgs](r)
	jobs.RegisterMaintenance[payenqueue.ReconcileArgs](r)
	RegisterReconciliationSchedule(r)
}

func RegisterReconciliationSchedule(r *jobs.Registry) {
	jobs.RegisterPeriodic[payenqueue.ReconcileArgs](r, payenqueue.Queue, time.Minute)
}
