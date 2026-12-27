package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/ingest"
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

func LocalWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	return localWorker(ctx, pool, maxWorkers, gateway, false)
}

func LocalBridgeWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	return localWorker(ctx, pool, maxWorkers, gateway, true)
}

func localWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway, bridge bool) (*jobs.Registry, error) {
	if maxWorkers < 1 || gateway == nil {
		return nil, jobs.ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := CheckLocalMode(startup, pool); err != nil {
		return nil, err
	}
	if err := CheckFactAccess(startup, pool); err != nil {
		return nil, err
	}
	return registerWorker(startup, maxWorkers, &Worker{Pool: pool, Gateway: gateway, OnSettledTx: RecordFactTx, bridge: bridge})
}

func EventsWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway,
	publication Publication,
) (*jobs.Registry, error) {
	return eventsWorker(ctx, pool, maxWorkers, gateway, publication, false)
}

func EventsBridgeWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway,
	publication Publication,
) (*jobs.Registry, error) {
	return eventsWorker(ctx, pool, maxWorkers, gateway, publication, true)
}

func eventsWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway,
	publication Publication, bridge bool,
) (*jobs.Registry, error) {
	if maxWorkers < 1 || gateway == nil {
		return nil, jobs.ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	onSettled, err := publication.Settlement()
	if err != nil {
		return nil, err
	}
	if err := CheckEventsMode(startup, pool); err != nil {
		return nil, err
	}
	if err := CheckPublicationAccess(startup, pool); err != nil {
		return nil, err
	}
	r, err := registerWorker(startup, maxWorkers, &Worker{Pool: pool, Gateway: gateway, OnSettledTx: onSettled, bridge: bridge})
	if err != nil {
		return nil, err
	}
	jobs.Know[outbox.PublishEventV1](r, outbox.Queue)
	return r, nil
}

func registerWorker(ctx context.Context, maxWorkers int, worker *Worker) (*jobs.Registry, error) {
	if err := worker.ValidateWorker(); err != nil {
		return nil, err
	}
	if err := jobs.CheckAccess(ctx, worker.Pool, "SELECT current_database()='payments'"); err != nil {
		return nil, err
	}
	if err := CheckAccess(ctx, worker.Pool); err != nil {
		return nil, err
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(worker.settlement().reconcile))
	return Complete(r), nil
}

func Complete(r *jobs.Registry) *jobs.Registry {
	jobs.Know[payenqueue.Args](r, payenqueue.Queue)
	return completeReconciliation(r)
}

func CompleteStripe(r *jobs.Registry) *jobs.Registry {
	jobs.Know[payenqueue.StripeArgs](r, payenqueue.StripeQueue)
	jobs.Know[ingest.Args](r, ingest.Queue)
	return completeReconciliation(r)
}

func completeReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.Know[payenqueue.ReconcileArgs](r, payenqueue.Queue)
	jobs.RegisterPeriodic[payenqueue.ReconcileArgs](r, payenqueue.Queue, time.Minute)
	return r
}
