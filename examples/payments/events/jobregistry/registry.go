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
	return payworker.EventsWorker(ctx, pool, maxWorkers, gateway, outcome.Publication())
}

func PaymentBridgeWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway payworker.Gateway) (*jobs.Registry, error) {
	return payworker.EventsBridgeWorker(ctx, pool, maxWorkers, gateway, outcome.Publication())
}

func Relay[W river.Worker[outbox.PublishEventV1]](worker W) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, outbox.Queue, 1, worker)
	return payworker.DeclareJobsAndScheduleReconciliation(r)
}
