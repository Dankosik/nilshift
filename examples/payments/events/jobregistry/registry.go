package jobregistry

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func PaymentWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway payworker.Gateway) (*jobs.Registry, error) {
	return withMaintenance(payworker.EventsWorker(ctx, pool, maxWorkers, gateway, publication))
}

func PaymentBridgeWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway payworker.Gateway) (*jobs.Registry, error) {
	return withMaintenance(payworker.EventsBridgeWorker(ctx, pool, maxWorkers, gateway, publication))
}

func publication(ctx context.Context, pool *pgxpool.Pool) (payworker.OnSettledTx, error) {
	if err := outcome.CheckAccess(ctx, pool); err != nil {
		return nil, err
	}
	return outcome.NewOnSettledTx()
}

func withMaintenance(r *jobs.Registry, err error) (*jobs.Registry, error) {
	if err != nil {
		return nil, err
	}
	jobs.RegisterMaintenance[outbox.PublishEventV1](r)
	return r, nil
}

func Relay[W river.Worker[outbox.PublishEventV1]](worker W) *jobs.Registry {
	r := jobs.NewRegistry()
	payworker.RegisterMaintenance(r)
	jobs.Register(r, outbox.Queue, 1, worker)
	return r
}
