// Package stripenotice processes ingested test-mode Stripe thin-event webhook
// receipts by looking up local PaymentIntent bindings, retrieving authoritative
// status from Stripe, and applying settlement facts transactionally.
package stripenotice

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
)

// Command builds a managed River worker command that consumes webhook_v1 jobs
// for test-mode Stripe payment notices, fetching PaymentIntent status with a
// read-only rk_test_ key and applying settlement according to plan.
func Command(plan payworker.SettlementPlan, transport http.RoundTripper) jobs.Command[stripepay.ReconcileConfig] {
	check := func(ctx context.Context, pool *pgxpool.Pool) error {
		return jobs.CheckAccessFor(ctx, pool, "stripe_notice", "SELECT "+schema.WorkerAccessSQL)
	}
	return stripepay.ReaderCommand(plan, transport, check, func(r *jobs.Registry, pool *pgxpool.Pool, reader *stripepay.Reader, settle *payworker.SettlementRecorder, count int) {
		source := stripe.Source{AccountID: reader.AccountID(), Scope: paymentstate.StripeWebhookScope}
		w := worker{pool: pool, source: source, reader: reader, settle: settle}
		jobs.RegisterWorker(r, count, river.WorkFunc(w.work))
	})
}
