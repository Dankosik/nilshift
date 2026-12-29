package stripepay

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/stripepay/maintenance"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

func WorkerCommand(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[WorkerConfig] {
	setup := workerSetup{plan: plan, transport: transport, check: checkExecution}
	return jobs.Command[WorkerConfig]{
		Owner:          paymentstate.StripeOwner,
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c WorkerConfig, _ *proc.Scope) (jobs.Assemble, error) {
			source := stripehook.Source{AccountID: c.AccountID}
			key, err := stripeclient.LoadWriteKey(source, c.WriteKeyFile)
			if err != nil {
				return nil, err
			}
			return setup.prepare(key, c.AccountID, c.MaxWorkers, func(r *jobs.Registry, pool *pgxpool.Pool,
				client *stripeclient.Client, settle *payworker.SettlementRecorder, count int,
			) {
				e := executor{pool: pool, source: source, client: client, record: settle}
				jobs.RegisterWorker(r, count, river.WorkFunc(e.work))
			})
		},
	}
}

func ReconcileCommand(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[ReconcileConfig] {
	return ReaderCommand(plan, transport, nil, func(r *jobs.Registry, pool *pgxpool.Pool,
		reader *Reader, settle *payworker.SettlementRecorder, count int,
	) {
		w := reconciler{pool: pool, reader: reader, settle: settle}
		jobs.RegisterWorker(r, count, river.WorkFunc(w.work))
	})
}

func ReaderCommand(plan payworker.SettlementPlan, transport http.RoundTripper,
	check func(context.Context, *pgxpool.Pool) error,
	register func(*jobs.Registry, *pgxpool.Pool, *Reader, *payworker.SettlementRecorder, int),
) jobs.Command[ReconcileConfig] {
	setup := workerSetup{plan: plan, transport: transport, check: check}
	return jobs.Command[ReconcileConfig]{
		Owner:          paymentstate.StripeOwner,
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c ReconcileConfig, _ *proc.Scope) (jobs.Assemble, error) {
			key, err := stripeclient.LoadReadKey(stripehook.Source{AccountID: c.AccountID}, c.ReadKeyFile)
			if err != nil {
				return nil, err
			}
			return setup.prepare(key, c.AccountID, c.MaxWorkers, func(r *jobs.Registry, pool *pgxpool.Pool,
				client *stripeclient.Client, settle *payworker.SettlementRecorder, count int,
			) {
				reader := &Reader{client: client, accountID: c.AccountID}
				register(r, pool, reader, settle, count)
			})
		},
	}
}

type workerSetup struct {
	plan      payworker.SettlementPlan
	transport http.RoundTripper
	check     func(context.Context, *pgxpool.Pool) error
}

func (s workerSetup) prepare(key stripeclient.Key, accountID string, maxWorkers int,
	register func(*jobs.Registry, *pgxpool.Pool, *stripeclient.Client, *payworker.SettlementRecorder, int),
) (jobs.Assemble, error) {
	count, err := payworker.ResolveMaxWorkers(maxWorkers)
	if err != nil {
		return nil, err
	}
	open, err := key.Prepare(accountID, s.transport)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
		r, settle, err := Settlement(ctx, pool, accountID, s.plan, s.check)
		if err != nil {
			return nil, err
		}
		client, err := open(ctx)
		if err != nil {
			return nil, err
		}
		if err := life.OwnClose(client.CloseIdleConnections); err != nil {
			return nil, err
		}
		register(r, pool, client, settle, count)
		return maintenance.DeclareJobsAndScheduleReconciliation(r), nil
	}, nil
}
