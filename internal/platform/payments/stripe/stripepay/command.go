package stripepay

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripeclient"
	"example.com/backend/internal/platform/proc"
)

// ReaderResources holds the verified River registry, database pool, read-only
// Stripe Reader, settlement recorder, and worker concurrency assembled for a
// read-only Stripe worker command.
type ReaderResources struct {
	Registry   *jobs.Registry
	Pool       *pgxpool.Pool
	Reader     *Reader
	Recorder   *payworker.SettlementRecorder
	MaxWorkers int
}

// WorkerCommand builds a managed test-mode Stripe settlement worker command
// that loads an rk_test_ write key, creates and binds PaymentIntents within a
// 24-hour window, confirms with pm_card_visa, and polls or stops for review on
// requires_action and binding conflicts.
func WorkerCommand(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[WorkerConfig] {
	setup := workerSetup{plan: plan, transport: transport, check: checkExecution}
	return jobs.Command[WorkerConfig]{
		Owner:          paymentstate.StripeOwner,
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c WorkerConfig, _ *proc.Scope) (jobs.Assemble, error) {
			source := testSource(c.AccountID)
			key, err := stripeclient.LoadWriteKey(source, c.WriteKeyFile)
			if err != nil {
				return nil, err
			}
			return setup.prepare(key, c.AccountID, c.MaxWorkers, func(res workerResources) {
				e := executor{pool: res.pool, source: source, client: res.client, record: res.recorder}
				jobs.RegisterWorker(res.registry, res.maxWorkers, river.WorkFunc(e.work))
			})
		},
	}
}

// ReconcileCommand builds a managed test-mode Stripe reconciliation worker
// command using a read-only rk_test_ key to poll overdue or targeted payments.
func ReconcileCommand(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[ReconcileConfig] {
	return ReaderCommand(plan, transport, nil, func(res ReaderResources) {
		w := reconciler{pool: res.Pool, reader: res.Reader, settle: res.Recorder}
		jobs.RegisterWorker(res.Registry, res.MaxWorkers, river.WorkFunc(w.work))
	})
}

// ReaderCommand builds a managed jobs.Command opening a read-only test-mode
// Stripe Reader and SettlementRecorder, delegating worker registration to
// register.
func ReaderCommand(
	plan payworker.SettlementPlan,
	transport http.RoundTripper,
	check func(context.Context, *pgxpool.Pool) error,
	register func(ReaderResources),
) jobs.Command[ReconcileConfig] {
	setup := workerSetup{plan: plan, transport: transport, check: check}
	return jobs.Command[ReconcileConfig]{
		Owner:          paymentstate.StripeOwner,
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c ReconcileConfig, _ *proc.Scope) (jobs.Assemble, error) {
			if register == nil {
				return nil, jobs.ErrRegistry
			}
			key, err := stripeclient.LoadReadKey(testSource(c.AccountID), c.ReadKeyFile)
			if err != nil {
				return nil, err
			}
			return setup.prepare(key, c.AccountID, c.MaxWorkers, func(res workerResources) {
				register(ReaderResources{
					Registry:   res.registry,
					Pool:       res.pool,
					Reader:     &Reader{client: res.client, accountID: c.AccountID},
					Recorder:   res.recorder,
					MaxWorkers: res.maxWorkers,
				})
			})
		},
	}
}

type workerResources struct {
	registry   *jobs.Registry
	pool       *pgxpool.Pool
	client     *stripeclient.Client
	recorder   *payworker.SettlementRecorder
	maxWorkers int
}

type workerSetup struct {
	plan      payworker.SettlementPlan
	transport http.RoundTripper
	check     func(context.Context, *pgxpool.Pool) error
}

func (s workerSetup) prepare(
	key stripeclient.Key,
	accountID string,
	maxWorkers int,
	register func(workerResources),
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
		register(workerResources{
			registry:   r,
			pool:       pool,
			client:     client,
			recorder:   settle,
			maxWorkers: count,
		})
		return r, nil
	}, nil
}
