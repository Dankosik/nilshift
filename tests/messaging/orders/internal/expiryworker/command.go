package expiryworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/messaging/orders/internal/expiry"
)

func Main(register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry) {
	var assemble func(context.Context, *pgxpool.Pool, jobs.Config, *proc.Scope) (*jobs.Registry, error)
	if register != nil {
		assemble = func(_ context.Context, pool *pgxpool.Pool, _ jobs.Config, life *proc.Scope) (*jobs.Registry, error) {
			return Assemble(pool, register, life)
		}
	}
	jobs.StandardCommand("orders", "tests/messaging/orders/etc/orders-jobs.yaml", assemble).Main()
}

func Assemble(pool *pgxpool.Pool, register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry, life *proc.Scope) (*jobs.Registry, error) {
	if pool == nil || register == nil {
		return nil, jobs.ErrRegistry
	}
	w := &Worker{Pool: pool}
	if err := life.Require(w.CheckPermissions); err != nil {
		return nil, err
	}
	return register(w), nil
}
