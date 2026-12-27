package stripepay

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/telemetry"
)

func WorkerCommand(plan payworker.SettlementPlan) jobs.Command[WorkerConfig] {
	return jobs.Command[WorkerConfig]{
		Owner:          paymentstate.StripeOwner,
		Postgres:       func(c *WorkerConfig) postgres.Config { return c.Postgres },
		Telemetry:      func(c *WorkerConfig) *telemetry.Config { return c.Telemetry },
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c WorkerConfig, _ *proc.Scope) (jobs.Assemble, error) {
			key, err := c.loadWriteKey()
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
				count, err := payworker.ResolveMaxWorkers(c.MaxWorkers)
				if err != nil {
					return nil, err
				}
				return worker(ctx, pool, c.AccountID, count, plan, func(ctx context.Context) (*stripeclient.Client, error) {
					client, err := key.Open(ctx, c.AccountID, nil)
					if err != nil {
						return nil, err
					}
					if err := life.OwnClose(client.CloseIdleConnections); err != nil {
						return nil, err
					}
					return client, nil
				})
			}, nil
		},
	}
}

func ReconcileCommand(plan payworker.SettlementPlan) jobs.Command[ReconcileConfig] {
	return ReaderCommand(func(ctx context.Context, pool *pgxpool.Pool, c ReconcileConfig, open ReaderOpener) (*jobs.Registry, error) {
		count, err := payworker.ResolveMaxWorkers(c.MaxWorkers)
		if err != nil {
			return nil, err
		}
		return reconcileWorker(ctx, pool, c.AccountID, count, plan, open)
	})
}

type ReaderOpener func(context.Context) (*Reader, error)

func ReaderCommand(assemble func(context.Context, *pgxpool.Pool, ReconcileConfig, ReaderOpener) (*jobs.Registry, error)) jobs.Command[ReconcileConfig] {
	return jobs.Command[ReconcileConfig]{
		Owner:          paymentstate.StripeOwner,
		Postgres:       func(c *ReconcileConfig) postgres.Config { return c.Postgres },
		Telemetry:      func(c *ReconcileConfig) *telemetry.Config { return c.Telemetry },
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c ReconcileConfig, _ *proc.Scope) (jobs.Assemble, error) {
			key, err := c.loadReadKey()
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
				return assemble(ctx, pool, c, func(ctx context.Context) (*Reader, error) {
					reader, err := openReader(ctx, key, c.AccountID, nil)
					if err != nil {
						return nil, err
					}
					if err := life.OwnClose(reader.CloseIdleConnections); err != nil {
						return nil, err
					}
					return reader, nil
				})
			}, nil
		},
	}
}
