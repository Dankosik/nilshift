package jobregistry

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func StripePublication(ctx context.Context, pool *pgxpool.Pool, r *jobs.Registry) (payworker.OnSettledTx, error) {
	if err := outcome.CheckAccess(ctx, pool); err != nil {
		return nil, err
	}
	jobs.RegisterMaintenance[outbox.PublishEventV1](r)
	return outcome.NewOnSettledTx()
}
