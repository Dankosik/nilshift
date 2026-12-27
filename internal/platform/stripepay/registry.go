package stripepay

import (
	"context"
	"net/http"
	"time"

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
	"example.com/backend/internal/platform/stripepay/maintenance"
	"example.com/backend/internal/platform/telemetry"
	stripehook "example.com/backend/internal/platform/webhook/stripe"
)

const StartupTimeout = 10 * time.Second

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

func openClient(ctx context.Context, key stripeclient.Key, account string, transport http.RoundTripper, life *proc.Scope) (*stripeclient.Client, error) {
	client, err := key.Open(ctx, account, transport)
	if err != nil {
		return nil, err
	}
	if life != nil {
		if err := life.OwnClose(client.CloseIdleConnections); err != nil {
			return nil, err
		}
	}
	return client, nil
}

func (c WorkerConfig) writeKey() (stripeclient.Key, error) {
	return stripeclient.WriteKey(stripehook.Source{AccountID: c.AccountID}, c.WriteKeyFile)
}

func (c *ReconcileConfig) readKey() (stripeclient.Key, error) {
	return stripeclient.ReadKey(stripehook.Source{AccountID: c.AccountID}, c.ReadKeyFile)
}

func (c *ReconcileConfig) Reader(ctx context.Context, transport http.RoundTripper) (*Reader, error) {
	return NewReader(ctx, stripehook.Source{AccountID: c.AccountID}, c.ReadKeyFile, transport)
}

func openReader(ctx context.Context, key stripeclient.Key, accountID string, transport http.RoundTripper, life *proc.Scope) (*Reader, error) {
	client, err := openClient(ctx, key, accountID, transport, life)
	if err != nil {
		return nil, err
	}
	return &Reader{client: client, accountID: accountID}, nil
}

type Publication func() payworker.Publication

func Settlement(ctx context.Context, pool *pgxpool.Pool, accountID string, publish Publication, check func(context.Context) error) (*jobs.Registry, payworker.OnSettledTx, error) {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	r.CheckAccess = func(ctx context.Context) error {
		if err := paymentstate.CheckStripe(ctx, pool, accountID); err != nil {
			return err
		}
		if err := jobs.CheckAccessFor(ctx, pool, "stripe_settlement_read", `SELECT has_table_privilege('app.payments','SELECT')
        AND has_table_privilege('app.payment_facts','SELECT')
        AND has_table_privilege('app.stripe_intents','SELECT')
        AND NOT has_any_column_privilege('app.stripe_intents','UPDATE')
        AND NOT has_table_privilege('app.stripe_intents','DELETE,TRUNCATE')`); err != nil {
			return err
		}
		if err := payworker.CheckSettlementAccess(ctx, pool, publish != nil); err != nil {
			return err
		}
		if check != nil {
			return check(ctx)
		}
		return nil
	}
	if err := r.CheckAccess(ctx); err != nil {
		return nil, nil, err
	}
	if publish == nil {
		return r, payworker.RecordFactTx, nil
	}
	settle, err := publish().Settlement()
	if err != nil {
		return nil, nil, err
	}
	jobs.Know[outbox.PublishEventV1](r, outbox.Queue)
	return r, settle, nil
}

func Worker(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig, transport http.RoundTripper, publish Publication) (*jobs.Registry, error) {
	return worker(ctx, pool, cfg, transport, publish, nil, nil)
}

func worker(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig, transport http.RoundTripper, publish Publication, key *stripeclient.Key, life *proc.Scope) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	if key == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, StartupTimeout)
		defer cancel()
		loaded, err := cfg.writeKey()
		if err != nil {
			return nil, err
		}
		key = &loaded
	}
	r, settle, err := Settlement(ctx, pool, cfg.AccountID, publish, func(ctx context.Context) error {
		return jobs.CheckAccessFor(ctx, pool, "stripe_execution", `SELECT has_table_privilege('app.stripe_intents','INSERT')
        AND has_table_privilege('app.stripe_dispatch','SELECT')
        AND has_column_privilege('app.stripe_dispatch','payment_id','INSERT')
        AND has_column_privilege('app.stripe_dispatch','confirm_authorized_at','UPDATE')
        AND has_column_privilege('app.stripe_dispatch','stop_reason','UPDATE')`)
	})
	if err != nil {
		return nil, err
	}
	source := stripehook.Source{AccountID: cfg.AccountID}
	client, err := openClient(ctx, *key, source.AccountID, transport, life)
	if err != nil {
		return nil, err
	}
	e := executor{pool: pool, source: source, client: client, onSettled: settle}
	jobs.Register(r, payenqueue.StripeQueue, count, river.WorkFunc(e.work))
	return maintenance.Complete(r), nil
}

func ReconcileWorker(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileConfig, transport http.RoundTripper, publish Publication) (*jobs.Registry, error) {
	return reconcileWorker(ctx, pool, cfg, transport, publish, nil)
}

func reconcileWorker(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileConfig, transport http.RoundTripper, publish Publication, open ReaderOpener) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	if open == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, StartupTimeout)
		defer cancel()
		key, err := cfg.readKey()
		if err != nil {
			return nil, err
		}
		open = func(ctx context.Context) (*Reader, error) {
			return openReader(ctx, key, cfg.AccountID, transport, nil)
		}
	}
	r, settle, err := Settlement(ctx, pool, cfg.AccountID, publish, nil)
	if err != nil {
		return nil, err
	}
	source := stripehook.Source{AccountID: cfg.AccountID}
	reader, err := open(ctx)
	if err != nil {
		return nil, err
	}
	w := reconciler{pool: pool, source: source, reader: reader, settle: settle}
	jobs.Register(r, payenqueue.Queue, count, river.WorkFunc(w.work))
	return maintenance.Complete(r), nil
}

func WorkerCommand(publish Publication) jobs.Command[WorkerConfig] {
	return jobs.Command[WorkerConfig]{
		Owner:          paymentstate.StripeOwner,
		Postgres:       func(c *WorkerConfig) postgres.Config { return c.Postgres },
		Telemetry:      func(c *WorkerConfig) *telemetry.Config { return c.Telemetry },
		StartupTimeout: StartupTimeout,
		Prepare: func(_ context.Context, c WorkerConfig, _ *proc.Scope) (jobs.Assemble, error) {
			key, err := c.writeKey()
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
				return worker(ctx, pool, c, nil, publish, &key, life)
			}, nil
		},
	}
}

func ReconcileCommand(publish Publication) jobs.Command[ReconcileConfig] {
	return ReaderCommand(func(ctx context.Context, pool *pgxpool.Pool, c ReconcileConfig, open ReaderOpener) (*jobs.Registry, error) {
		return reconcileWorker(ctx, pool, c, nil, publish, open)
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
			key, err := c.readKey()
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
				return assemble(ctx, pool, c, func(ctx context.Context) (*Reader, error) {
					return openReader(ctx, key, c.AccountID, nil, life)
				})
			}, nil
		},
	}
}
