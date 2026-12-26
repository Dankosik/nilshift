package stripenotice

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/examples/payments/internal/stripepay"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
)

func Command(publish stripepay.Publication) jobs.Command[stripepay.ReconcileConfig] {
	return jobs.Command[stripepay.ReconcileConfig]{
		Owner:     paymentstate.StripeOwner,
		Postgres:  func(c *stripepay.ReconcileConfig) postgres.Config { return c.Postgres },
		Telemetry: func(c *stripepay.ReconcileConfig) *telemetry.Config { return c.Telemetry },
		Run: func(ctx context.Context, pool *pgxpool.Pool, c stripepay.ReconcileConfig) error {
			r, err := Register(ctx, pool, c, nil, publish)
			if err != nil {
				return err
			}
			return jobs.Run(ctx, pool, r)
		},
	}
}

func Register(parent context.Context, pool *pgxpool.Pool, c stripepay.ReconcileConfig, transport http.RoundTripper, publish stripepay.Publication) (*jobs.Registry, error) {
	maxWorkers, err := payworker.ResolveMaxWorkers(c.MaxWorkers)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	settle, err := stripepay.Settlement(ctx, pool, c.AccountID, r, publish)
	if err != nil {
		return nil, err
	}
	if err := jobs.CheckAccess(ctx, pool, "SELECT "+schema.WorkerAccessSQL+" AND has_table_privilege('app.stripe_intents','SELECT')"); err != nil {
		return nil, err
	}
	source := stripe.Source{AccountID: c.AccountID, Scope: paymentstate.StripeWebhookScope}
	reader, err := stripepay.NewReader(ctx, source, c.ReadKeyFile, transport)
	if err != nil {
		return nil, err
	}
	w := worker{pool: pool, source: source, reader: reader, settle: settle}
	payworker.RegisterStripeMaintenance(r)
	jobs.Register(r, ingest.Queue, maxWorkers, river.WorkFunc(w.work))
	return r, nil
}
