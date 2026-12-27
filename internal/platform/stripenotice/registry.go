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
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
)

func Command(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[stripepay.ReconcileConfig] {
	check := func(ctx context.Context, pool *pgxpool.Pool) error {
		return jobs.CheckAccessFor(ctx, pool, "stripe_notice", "SELECT "+schema.WorkerAccessSQL)
	}
	return stripepay.ReaderCommand(plan, transport, check, func(r *jobs.Registry, pool *pgxpool.Pool, reader *stripepay.Reader, settle *payworker.SettlementRecorder, count int) {
		source := stripe.Source{AccountID: reader.AccountID(), Scope: paymentstate.StripeWebhookScope}
		w := worker{pool: pool, source: source, reader: reader, settle: settle}
		jobs.Register(r, ingest.Queue, count, river.WorkFunc(w.work))
	})
}
