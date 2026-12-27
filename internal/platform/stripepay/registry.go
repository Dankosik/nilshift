package stripepay

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripeclient"
	"example.com/backend/internal/platform/stripepay/maintenance"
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

func (c WorkerConfig) loadWriteKey() (stripeclient.Key, error) {
	return stripeclient.LoadWriteKey(stripehook.Source{AccountID: c.AccountID}, c.WriteKeyFile)
}

func Settlement(ctx context.Context, pool *pgxpool.Pool, accountID string, plan payworker.SettlementPlan, check func(context.Context) error) (*jobs.Registry, *payworker.SettlementRecorder, error) {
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
		if err := plan.CheckAccess(ctx, pool); err != nil {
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
	settle, err := plan.Recorder()
	if err != nil {
		return nil, nil, err
	}
	plan.DeclareJobs(r)
	return r, settle, nil
}

func Worker(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig, transport http.RoundTripper, plan payworker.SettlementPlan) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, StartupTimeout)
	defer cancel()
	key, err := cfg.loadWriteKey()
	if err != nil {
		return nil, err
	}
	return worker(ctx, pool, cfg.AccountID, count, plan, func(ctx context.Context) (*stripeclient.Client, error) {
		return key.Open(ctx, cfg.AccountID, transport)
	})
}

func worker(ctx context.Context, pool *pgxpool.Pool, accountID string, count int, plan payworker.SettlementPlan, open func(context.Context) (*stripeclient.Client, error)) (*jobs.Registry, error) {
	r, settle, err := Settlement(ctx, pool, accountID, plan, func(ctx context.Context) error {
		return jobs.CheckAccessFor(ctx, pool, "stripe_execution", `SELECT has_table_privilege('app.stripe_intents','INSERT')
        AND has_table_privilege('app.stripe_dispatch','SELECT')
        AND has_column_privilege('app.stripe_dispatch','payment_id','INSERT')
        AND has_column_privilege('app.stripe_dispatch','confirm_authorized_at','UPDATE')
        AND has_column_privilege('app.stripe_dispatch','stop_reason','UPDATE')`)
	})
	if err != nil {
		return nil, err
	}
	client, err := open(ctx)
	if err != nil {
		return nil, err
	}
	e := executor{pool: pool, source: stripehook.Source{AccountID: accountID}, client: client, record: settle}
	jobs.Register(r, payenqueue.StripeQueue, count, river.WorkFunc(e.work))
	return maintenance.DeclareJobsAndScheduleReconciliation(r), nil
}

func ReconcileWorker(ctx context.Context, pool *pgxpool.Pool, cfg ReconcileConfig, transport http.RoundTripper, plan payworker.SettlementPlan) (*jobs.Registry, error) {
	count, err := payworker.ResolveMaxWorkers(cfg.MaxWorkers)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, StartupTimeout)
	defer cancel()
	key, err := cfg.loadReadKey()
	if err != nil {
		return nil, err
	}
	return reconcileWorker(ctx, pool, cfg.AccountID, count, plan, func(ctx context.Context) (*Reader, error) {
		return openReader(ctx, key, cfg.AccountID, transport)
	})
}

func reconcileWorker(ctx context.Context, pool *pgxpool.Pool, accountID string, count int, plan payworker.SettlementPlan, open ReaderOpener) (*jobs.Registry, error) {
	r, settle, err := Settlement(ctx, pool, accountID, plan, nil)
	if err != nil {
		return nil, err
	}
	reader, err := open(ctx)
	if err != nil {
		return nil, err
	}
	w := reconciler{pool: pool, source: stripehook.Source{AccountID: accountID}, reader: reader, settle: settle}
	jobs.Register(r, payenqueue.Queue, count, river.WorkFunc(w.work))
	return maintenance.DeclareJobsAndScheduleReconciliation(r), nil
}
