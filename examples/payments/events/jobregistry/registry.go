package jobregistry

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/jobs"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func PaymentWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway payworker.Gateway) (*jobs.Registry, error) {
	return payworker.EventsWorker(ctx, pool, maxWorkers, gateway, outcome.Publication())
}
