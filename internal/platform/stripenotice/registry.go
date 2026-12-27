package stripenotice

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripepay"
	"example.com/backend/internal/platform/stripepay/maintenance"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
)

func Command(plan payworker.SettlementPlan) jobs.Command[stripepay.ReconcileConfig] {
	return stripepay.ReaderCommand(func(ctx context.Context, pool *pgxpool.Pool, c stripepay.ReconcileConfig, open stripepay.ReaderOpener) (*jobs.Registry, error) {
		return register(ctx, pool, c, plan, open)
	})
}

func Register(parent context.Context, pool *pgxpool.Pool, c stripepay.ReconcileConfig, transport http.RoundTripper, plan payworker.SettlementPlan) (*jobs.Registry, error) {
	return register(parent, pool, c, plan, func(ctx context.Context) (*stripepay.Reader, error) {
		return c.Reader(ctx, transport)
	})
}

func register(parent context.Context, pool *pgxpool.Pool, c stripepay.ReconcileConfig, plan payworker.SettlementPlan, open stripepay.ReaderOpener) (*jobs.Registry, error) {
	maxWorkers, err := payworker.ResolveMaxWorkers(c.MaxWorkers)
	if err != nil {
		return nil, err
	}
	ctx := parent
	if _, bounded := parent.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parent, stripepay.StartupTimeout)
		defer cancel()
	}
	r, settle, err := stripepay.Settlement(ctx, pool, c.AccountID, plan, func(ctx context.Context) error {
		return jobs.CheckAccessFor(ctx, pool, "stripe_notice", "SELECT "+schema.WorkerAccessSQL)
	})
	if err != nil {
		return nil, err
	}
	source := stripe.Source{AccountID: c.AccountID, Scope: paymentstate.StripeWebhookScope}
	reader, err := open(ctx)
	if err != nil {
		return nil, err
	}
	w := worker{pool: pool, source: source, reader: reader, settle: settle}
	jobs.Register(r, ingest.Queue, maxWorkers, river.WorkFunc(w.work))
	return maintenance.DeclareJobsAndScheduleReconciliation(r), nil
}
