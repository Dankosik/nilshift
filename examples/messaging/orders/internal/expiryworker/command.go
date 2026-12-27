package expiryworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/worker"
)

func Main(register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry) {
	jobs.Main("orders", "examples/messaging/orders/etc/orders-jobs.yaml", func(ctx context.Context, pool *pgxpool.Pool) error {
		return Run(ctx, pool, register, nil)
	})
}

func Run(ctx context.Context, pool *pgxpool.Pool, register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry, beforeIntake worker.BeforeIntake) error {
	if register == nil || pool == nil {
		return jobs.ErrRegistry
	}
	w := &Worker{Pool: pool}
	runner := jobs.Runner{CheckAccess: w.CheckPermissions, BeforeIntake: beforeIntake}
	return runner.Run(ctx, pool, register(w))
}
