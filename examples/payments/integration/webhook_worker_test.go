//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/payments/internal/stripenotice"
	"example.com/backend/examples/payments/internal/stripepay"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func (f *webhookFlow) payment(t *testing.T, intent string) string {
	t.Helper()
	ctx := t.Context()
	id := uuid.NewV7().String()
	_, err := f.db.Exec(ctx, `INSERT INTO app.payments
		(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, stripe_account, pay_by,
		 status, uncertain_since, dispatch_count, river_job_id)
		VALUES ($1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 1200, 'USD', $2,
		now()-interval '1 minute', 'uncertain', now(), 1, 12345)`, id, f.source.AccountID)
	check(t, err)
	if intent != "" {
		f.bind(t, id, intent)
	}
	return id
}

func (f *webhookFlow) bind(t *testing.T, id, intent string) {
	t.Helper()
	ctx := t.Context()
	check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
		return stripepay.BindTx(ctx, tx, f.source, id, intent)
	}))
}

func inquiryTransport(t *testing.T, reply func(http.ResponseWriter, *http.Request)) http.RoundTripper {
	t.Helper()
	return stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected Stripe %s request", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path == "/v1/account" {
			_, _ = w.Write([]byte(`{"object":"account","id":"acct_shop"}`))
			return
		}
		reply(w, r)
	})
}

func stripeReply(w http.ResponseWriter, status, charge string) {
	_, _ = fmt.Fprintf(w, `{"object":"payment_intent","id":"pi_order","livemode":false,"currency":"usd","amount":1200,
		"amount_received":1200,"status":%q,"latest_charge":%q}`, status, charge)
}

func (f *webhookFlow) serve(t *testing.T, publish stripepay.Publication, transport http.RoundTripper) {
	t.Helper()
	ctx := t.Context()
	registry, err := stripenotice.Register(ctx, f.worker, stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}, transport, publish)
	check(t, err)
	done, wait, _ := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, registry) })
	awaitSQLOrDone(t, ctx, f.db, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(SELECT FROM app.river_leader)`)
}

func TestStripeNoticeSettlement(t *testing.T) {
	f := stripeWebhook(t, false)
	id := f.payment(t, "pi_order")
	f.post(t, stripeBody("evt_initial", "succeeded", "pi_order"))
	f.serve(t, nil, inquiryTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/payment_intents/pi_order" {
			t.Errorf("wrong target %s", r.URL.Path)
		}
		stripeReply(w, "succeeded", "ch_full")
	}))
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (SELECT FROM app.webhook_events e
		JOIN app.river_job j ON j.id=e.river_job_id JOIN app.payment_facts fact ON fact.event_id::text=e.reference
		JOIN app.payments p USING(payment_id) WHERE p.payment_id=$1 AND e.state='completed' AND e.outcome='applied'
		AND j.state='completed' AND p.status='succeeded' AND p.river_job_id=12345 AND p.dispatch_count=1
		AND fact.provider_charge_id='ch_full' AND fact.evidence_source='provider_inquiry'
		)`, id)
}
