package expiryworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
)

func Main(register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry) {
	cmd := jobs.Command[jobs.Config]{
		Owner:      "orders",
		ConfigFile: "examples/messaging/orders/etc/orders-jobs.yaml",
		Postgres:   func(c *jobs.Config) postgres.Config { return c.Postgres },
		Telemetry:  func(c *jobs.Config) *telemetry.Config { return c.Telemetry },
		CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
			return (&Worker{Pool: pool}).CheckPermissions(ctx)
		},
	}
	if register != nil {
		cmd.Assemble = func(_ context.Context, pool *pgxpool.Pool, _ jobs.Config, _ *proc.Scope) (*jobs.Registry, error) {
			return register(&Worker{Pool: pool}), nil
		}
	}
	cmd.Main()
}
