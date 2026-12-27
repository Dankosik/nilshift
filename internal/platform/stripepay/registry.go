package stripepay

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/webhook/ingest"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type WorkerConfig struct {
	payworker.WorkerConfig `yaml:",inline"`
	AccountID              string `yaml:"AccountID"`
	WriteKeyFile           string `yaml:"WriteKeyFile"`
}

type ReconcileConfig struct {
	payworker.WorkerConfig `yaml:",inline"`
	AccountID              string `yaml:"AccountID"`
	ReadKeyFile            string `yaml:"ReadKeyFile"`
}

type Publication func(context.Context, *pgxpool.Pool, *jobs.Registry) (payworker.OnSettledTx, error)

func setup(ctx context.Context, pool *pgxpool.Pool, accountID string, publish Publication) (*jobs.Registry, payworker.OnSettledTx, error) {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.RegisterMaintenance[ingest.Args](r)
	payworker.RegisterReconciliationSchedule(r)
	settle, err := Settlement(ctx, pool, accountID, r, publish)
	if err != nil {
		return nil, nil, err
	}
	return r, settle, nil
}

func Settlement(ctx context.Context, pool *pgxpool.Pool, accountID string, r *jobs.Registry, publish Publication) (payworker.OnSettledTx, error) {
	if err := paymentstate.CheckStripe(ctx, pool, accountID); err != nil {
		return nil, err
	}
	if err := jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.stripe_intents','SELECT')
        AND NOT has_any_column_privilege('app.stripe_intents','UPDATE')
        AND NOT has_table_privilege('app.stripe_intents','DELETE,TRUNCATE')`); err != nil {
		return nil, err
	}
	if err := payworker.CheckAccess(ctx, pool); err != nil {
		return nil, err
	}
	if err := payworker.CheckFactAccess(ctx, pool); err != nil {
		return nil, err
	}
	if publish == nil {
		if err := payworker.CheckLocalMode(ctx, pool); err != nil {
			return nil, err
		}
		return payworker.RecordFactTx, nil
	}
	if err := payworker.CheckEventsMode(ctx, pool); err != nil {
		return nil, err
	}
	settle, err := publish(ctx, pool, r)
	if err != nil {
		return nil, err
	}
	if settle == nil {
		return nil, jobs.ErrRegistry
	}
	return settle, nil
}

func Worker(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig, transport http.RoundTripper, publish Publication) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	r, settle, err := setup(startup, pool, cfg.AccountID, publish)
	if err != nil {
		return nil, err
	}
	if err := jobs.CheckAccess(startup, pool, `SELECT has_table_privilege('app.stripe_intents','INSERT')
        AND has_table_privilege('app.stripe_dispatch','SELECT')
        AND has_column_privilege('app.stripe_dispatch','payment_id','INSERT')
        AND has_column_privilege('app.stripe_dispatch','confirm_authorized_at','UPDATE')
        AND has_column_privilege('app.stripe_dispatch','stop_reason','UPDATE')`); err != nil {
		return nil, err
	}
	source := stripehook.Source{AccountID: cfg.AccountID}
	key, err := stripeclient.WriteKey(source, cfg.WriteKeyFile)
	if err != nil {
		return nil, err
	}
	client, err := key.Open(startup, source.AccountID, transport)
	if err != nil {
		return nil, err
	}
	e := executor{pool: pool, source: source, client: client, onSettled: settle}
	jobs.Register(r, payenqueue.StripeQueue, count, river.WorkFunc(e.work))
	jobs.RegisterMaintenance[payenqueue.ReconcileArgs](r)
	return r, nil
}

func ReconcileWorker(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileConfig, transport http.RoundTripper, publish Publication) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	r, settle, err := setup(startup, pool, cfg.AccountID, publish)
	if err != nil {
		return nil, err
	}
	source := stripehook.Source{AccountID: cfg.AccountID}
	reader, err := NewReader(startup, source, cfg.ReadKeyFile, transport)
	if err != nil {
		return nil, err
	}
	jobs.RegisterMaintenance[payenqueue.StripeArgs](r)
	jobs.Register(r, payenqueue.Queue, count, river.WorkFunc(func(ctx context.Context, job *river.Job[payenqueue.ReconcileArgs]) error {
		var binding Binding
		status := func(ctx context.Context, id string) (payworker.ChargeResult, bool, error) {
			b, err := ByPayment(ctx, pool, source, id)
			if err != nil {
				return payworker.ChargeResult{}, false, err
			}
			binding = b
			res, err := reader.Retrieve(ctx, b)
			return res, err == nil, err
		}
		return payworker.Reconcile(ctx, pool, job, settle, status, func(ctx context.Context, tx pgx.Tx) error {
			err := binding.checkTx(ctx, tx)
			if errors.Is(err, ErrBindingConflict) {
				return river.JobCancel(err)
			}
			return err
		})
	}))
	return r, nil
}

func WorkerCommand(publish Publication) jobs.Command[WorkerConfig] {
	return jobs.Command[WorkerConfig]{
		Owner:     paymentstate.StripeOwner,
		Postgres:  func(c *WorkerConfig) postgres.Config { return c.Postgres },
		Telemetry: func(c *WorkerConfig) *telemetry.Config { return c.Telemetry },
		Run: func(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig) error {
			r, err := Worker(ctx, pool, cfg, nil, publish)
			if err != nil {
				return err
			}
			return jobs.Run(ctx, pool, r)
		},
	}
}

func ReconcileCommand(publish Publication) jobs.Command[ReconcileConfig] {
	return jobs.Command[ReconcileConfig]{
		Owner:     paymentstate.StripeOwner,
		Postgres:  func(c *ReconcileConfig) postgres.Config { return c.Postgres },
		Telemetry: func(c *ReconcileConfig) *telemetry.Config { return c.Telemetry },
		Run: func(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileConfig) error {
			r, err := ReconcileWorker(ctx, pool, cfg, nil, publish)
			if err != nil {
				return err
			}
			return jobs.Run(ctx, pool, r)
		},
	}
}
