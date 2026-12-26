package jobregistry

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments/events/outcome"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

func PaymentWorker(pool *pgxpool.Pool, maxWorkers int, gateway payworker.Gateway) (*payworker.Runner, error) {
	return withMaintenance(payworker.EventsWorker(pool, maxWorkers, gateway, outcome.CheckAccess, outcome.NewOnSettledTx))
}

func PaymentBridgeWorker(pool *pgxpool.Pool, maxWorkers int, gateway payworker.Gateway) (*payworker.Runner, error) {
	return withMaintenance(payworker.EventsBridgeWorker(pool, maxWorkers, gateway, outcome.CheckAccess, outcome.NewOnSettledTx))
}

func withMaintenance(r *payworker.Runner, err error) (*payworker.Runner, error) {
	if err != nil {
		return nil, err
	}
	jobs.RegisterMaintenance[outbox.PublishEventV1](r.Registry)
	return r, nil
}

func Relay[W river.Worker[outbox.PublishEventV1]](worker W) *jobs.Registry {
	r := jobs.NewRegistry()
	payworker.RegisterMaintenance(r)
	jobs.Register(r, outbox.Queue, 1, worker)
	return r
}
