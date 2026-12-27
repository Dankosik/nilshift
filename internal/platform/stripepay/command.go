package stripepay

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/stripepay/maintenance"
	"example.com/backend/internal/platform/telemetry"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

func WorkerCommand(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[WorkerConfig] {
	return jobs.Command[WorkerConfig]{
		Owner:          paymentstate.StripeOwner,
		Postgres:       func(c *WorkerConfig) postgres.Config { return c.Postgres },
		Telemetry:      func(c *WorkerConfig) *telemetry.Config { return c.Telemetry },
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c WorkerConfig, _ *proc.Scope) (jobs.Assemble, error) {
			source := stripehook.Source{AccountID: c.AccountID}
			key, err := stripeclient.LoadWriteKey(source, c.WriteKeyFile)
			if err != nil {
				return nil, err
			}
			count, err := payworker.ResolveMaxWorkers(c.MaxWorkers)
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
				r, settle, err := Settlement(ctx, pool, c.AccountID, plan, checkExecution)
				if err != nil {
					return nil, err
				}
				client, err := key.Open(ctx, c.AccountID, transport)
				if err != nil {
					return nil, err
				}
				if err := life.OwnClose(client.CloseIdleConnections); err != nil {
					return nil, err
				}
				e := executor{pool: pool, source: source, client: client, record: settle}
				jobs.Register(r, payenqueue.StripeQueue, count, river.WorkFunc(e.work))
				return maintenance.DeclareJobsAndScheduleReconciliation(r), nil
			}, nil
		},
	}
}

func ReconcileCommand(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[ReconcileConfig] {
	return ReaderCommand(plan, transport, nil, func(r *jobs.Registry, pool *pgxpool.Pool, reader *Reader, settle *payworker.SettlementRecorder, count int) {
		w := reconciler{pool: pool, source: stripehook.Source{AccountID: reader.AccountID()}, reader: reader, settle: settle}
		jobs.Register(r, payenqueue.Queue, count, river.WorkFunc(w.work))
	})
}

func ReaderCommand(plan payworker.SettlementPlan, transport http.RoundTripper, check func(context.Context, *pgxpool.Pool) error, register func(*jobs.Registry, *pgxpool.Pool, *Reader, *payworker.SettlementRecorder, int)) jobs.Command[ReconcileConfig] {
	return jobs.Command[ReconcileConfig]{
		Owner:          paymentstate.StripeOwner,
		Postgres:       func(c *ReconcileConfig) postgres.Config { return c.Postgres },
		Telemetry:      func(c *ReconcileConfig) *telemetry.Config { return c.Telemetry },
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c ReconcileConfig, _ *proc.Scope) (jobs.Assemble, error) {
			key, err := stripeclient.LoadReadKey(stripehook.Source{AccountID: c.AccountID}, c.ReadKeyFile)
			if err != nil {
				return nil, err
			}
			count, err := payworker.ResolveMaxWorkers(c.MaxWorkers)
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
				r, settle, err := Settlement(ctx, pool, c.AccountID, plan, check)
				if err != nil {
					return nil, err
				}
				reader, err := openReader(ctx, key, c.AccountID, transport)
				if err != nil {
					return nil, err
				}
				if err := life.OwnClose(reader.CloseIdleConnections); err != nil {
					return nil, err
				}
				register(r, pool, reader, settle, count)
				return maintenance.DeclareJobsAndScheduleReconciliation(r), nil
			}, nil
		},
	}
}
