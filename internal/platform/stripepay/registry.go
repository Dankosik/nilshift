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
	"example.com/backend/internal/platform/outbox/record"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/telemetry"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

type WorkerConfig struct {
	payworker.WorkerConfig `yaml:",inline"`
	AccountID              string `yaml:"AccountID"`
	WriteKeyFile           string `yaml:"WriteKeyFile"`
	prepared               *credential
}

type ReconcileConfig struct {
	payworker.WorkerConfig `yaml:",inline"`
	AccountID              string `yaml:"AccountID"`
	ReadKeyFile            string `yaml:"ReadKeyFile"`
	prepared               *credential
}

type credential struct {
	key  stripeclient.Key
	life *proc.Scope
}

func (c *credential) open(ctx context.Context, account string, transport http.RoundTripper) (*stripeclient.Client, error) {
	client, err := c.key.Open(ctx, account, transport)
	if err != nil {
		return nil, err
	}
	if c.life != nil {
		if err := c.life.OnClose(func(context.Context) error { client.CloseIdleConnections(); return nil }); err != nil {
			client.CloseIdleConnections()
			return nil, err
		}
	}
	return client, nil
}

func (c *WorkerConfig) prepare(life *proc.Scope) error {
	key, err := stripeclient.WriteKey(stripehook.Source{AccountID: c.AccountID}, c.WriteKeyFile)
	if err != nil {
		return err
	}
	c.prepared = &credential{key: key, life: life}
	return nil
}

func (c *ReconcileConfig) Prepare(life *proc.Scope) error {
	key, err := stripeclient.ReadKey(stripehook.Source{AccountID: c.AccountID}, c.ReadKeyFile)
	if err != nil {
		return err
	}
	c.prepared = &credential{key: key, life: life}
	return nil
}

func (c *ReconcileConfig) Reader(ctx context.Context, transport http.RoundTripper) (*Reader, error) {
	if c.prepared == nil {
		if err := c.Prepare(nil); err != nil {
			return nil, err
		}
	}
	client, err := c.prepared.open(ctx, c.AccountID, transport)
	if err != nil {
		return nil, err
	}
	return &Reader{client: client, accountID: c.AccountID}, nil
}

type Publication func() payworker.Publication

func setup(ctx context.Context, pool *pgxpool.Pool, accountID string, publish Publication) (*jobs.Registry, payworker.OnSettledTx, error) {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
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
	if publish == nil {
		if err := payworker.CheckFactAccess(ctx, pool); err != nil {
			return nil, err
		}
		if err := payworker.CheckLocalMode(ctx, pool); err != nil {
			return nil, err
		}
		return payworker.RecordFactTx, nil
	}
	if err := payworker.CheckEventsMode(ctx, pool); err != nil {
		return nil, err
	}
	if err := payworker.CheckPublicationAccess(ctx, pool); err != nil {
		return nil, err
	}
	jobs.Know[outbox.PublishEventV1](r, outbox.Queue)
	return publish().Settlement()
}

func Worker(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig, transport http.RoundTripper, publish Publication) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	if cfg.prepared == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := cfg.prepare(nil); err != nil {
			return nil, err
		}
	}
	r, settle, err := setup(ctx, pool, cfg.AccountID, publish)
	if err != nil {
		return nil, err
	}
	if err := jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.stripe_intents','INSERT')
        AND has_table_privilege('app.stripe_dispatch','SELECT')
        AND has_column_privilege('app.stripe_dispatch','payment_id','INSERT')
        AND has_column_privilege('app.stripe_dispatch','confirm_authorized_at','UPDATE')
        AND has_column_privilege('app.stripe_dispatch','stop_reason','UPDATE')`); err != nil {
		return nil, err
	}
	source := stripehook.Source{AccountID: cfg.AccountID}
	client, err := cfg.prepared.open(ctx, source.AccountID, transport)
	if err != nil {
		return nil, err
	}
	e := executor{pool: pool, source: source, client: client, onSettled: settle}
	jobs.Register(r, payenqueue.StripeQueue, count, river.WorkFunc(e.work))
	return payworker.CompleteStripe(r), nil
}

func ReconcileWorker(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileConfig, transport http.RoundTripper, publish Publication) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	if cfg.prepared == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := cfg.Prepare(nil); err != nil {
			return nil, err
		}
	}
	r, settle, err := setup(ctx, pool, cfg.AccountID, publish)
	if err != nil {
		return nil, err
	}
	source := stripehook.Source{AccountID: cfg.AccountID}
	reader, err := cfg.Reader(ctx, transport)
	if err != nil {
		return nil, err
	}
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
	return payworker.CompleteStripe(r), nil
}

func WorkerCommand(publish Publication) jobs.Command[WorkerConfig] {
	return jobs.Command[WorkerConfig]{
		Owner:          paymentstate.StripeOwner,
		Postgres:       func(c *WorkerConfig) postgres.Config { return c.Postgres },
		Telemetry:      func(c *WorkerConfig) *telemetry.Config { return c.Telemetry },
		StartupTimeout: 10 * time.Second,
		Prepare:        func(_ context.Context, c *WorkerConfig, life *proc.Scope) error { return c.prepare(life) },
		Assemble: func(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig, _ *proc.Scope) (*jobs.Registry, error) {
			return Worker(ctx, pool, cfg, nil, publish)
		},
	}
}

func ReconcileCommand(publish Publication) jobs.Command[ReconcileConfig] {
	return jobs.Command[ReconcileConfig]{
		Owner:          paymentstate.StripeOwner,
		Postgres:       func(c *ReconcileConfig) postgres.Config { return c.Postgres },
		Telemetry:      func(c *ReconcileConfig) *telemetry.Config { return c.Telemetry },
		StartupTimeout: 10 * time.Second,
		Prepare:        func(_ context.Context, c *ReconcileConfig, life *proc.Scope) error { return c.Prepare(life) },
		Assemble: func(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileConfig, _ *proc.Scope) (*jobs.Registry, error) {
			return ReconcileWorker(ctx, pool, cfg, nil, publish)
		},
	}
}
