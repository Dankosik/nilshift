//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/stripenotice"
	"example.com/backend/internal/platform/stripepay"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func (f *webhookFlow) payment(t *testing.T, intent string) string {
	t.Helper()
	ctx := t.Context()
	id := uuid.NewV7().String()
	_, err := f.db.Exec(ctx, `INSERT INTO app.payments
		(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, stripe_account, pay_by,
		 status, uncertain_since, dispatch_count, river_job_id,payment_token)
		VALUES ($1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 1200, 'USD', $2,
		now()-interval '1 minute', 'uncertain', now(), 1, 12345,'tok_stripe_visa')`, id, f.source.AccountID)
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

func (f *webhookFlow) serve(t *testing.T, publish payworker.SettlementPlan, transport http.RoundTripper) {
	t.Helper()
	ctx := t.Context()
	registry, err := assembleStripe(t, f.worker, stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}, stripenotice.Command(publish, transport))
	check(t, err)
	done, wait, _ := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, registry) })
	awaitSQLOrDone(t, ctx, f.db, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(SELECT FROM app.river_leader)`)
}

func (f *webhookFlow) conflictAfterSettlement(t *testing.T) {
	f.reset(t)
	id := f.payment(t, "pi_order")
	var conflict atomic.Bool
	f.post(t, stripeBody("evt_initial", "succeeded", "pi_order"))
	f.serve(t, payworker.LocalSettlement(), inquiryTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/payment_intents/pi_order" {
			t.Errorf("wrong target %s", r.URL.Path)
		}
		if conflict.Load() {
			stripeReply(w, "succeeded", "ch_other")
			return
		}
		stripeReply(w, "succeeded", "ch_full")
	}))
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (SELECT FROM app.webhook_events e
		JOIN app.river_job j ON j.id=e.river_job_id JOIN app.payment_facts fact ON fact.event_id::text=e.reference
		JOIN app.payments p USING(payment_id) WHERE p.payment_id=$1 AND e.state='completed' AND e.outcome='applied'
		AND j.state='completed' AND p.status='succeeded' AND p.river_job_id=12345 AND p.dispatch_count=1
		AND fact.provider_charge_id='ch_full' AND fact.evidence_source='provider_inquiry'
		)`, id)
	conflict.Store(true)
	f.post(t, stripeBody("evt_initial", "succeeded", "pi_changed"))
	f.post(t, stripeBody("evt_second", "succeeded", "pi_order"))
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT
		EXISTS(SELECT FROM app.webhook_events WHERE provider_event_id='evt_initial' AND state='completed' AND outcome='applied')
		AND EXISTS(SELECT FROM app.webhook_events WHERE provider_event_id='evt_second' AND state='blocked' AND blocked_reason='payment_dispute')
		AND EXISTS(SELECT FROM app.payment_disputes WHERE payment_id=$1 AND provider_charge_id='ch_other')
		AND (SELECT count(*)=1 FROM app.webhook_conflicts)
		AND (SELECT count(*)=1 AND bool_and(provider_charge_id='ch_full') FROM app.payment_facts)`, id)
}

func (f *webhookFlow) conflictDuringInquiry(t *testing.T) {
	f.reset(t)
	id := f.payment(t, "pi_order")
	f.post(t, stripeBody("evt_race", "succeeded", "pi_order"))
	transport, started, resume := heldInquiry(t)
	f.serve(t, payworker.LocalSettlement(), transport)
	started()
	f.post(t, stripeBody("evt_race", "succeeded", "pi_changed"))
	resume()
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (SELECT FROM app.webhook_events e
		JOIN app.river_job j ON j.id=e.river_job_id WHERE e.state='blocked' AND j.state='cancelled')
		AND NOT EXISTS(TABLE app.payment_facts) AND NOT EXISTS(TABLE app.payment_disputes)
		AND EXISTS(SELECT FROM app.stripe_intents WHERE payment_id=$1 AND intent_id='pi_order')`, id)
	f.reconcile(t, payworker.LocalSettlement(), transport)
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(SELECT FROM app.payment_facts
		WHERE payment_id=$1 AND provider_charge_id='ch_full') AND EXISTS(SELECT FROM app.webhook_events WHERE state='blocked')`, id)
}

func (f *webhookFlow) recoverPending(t *testing.T) {
	f.reset(t)
	ctx := t.Context()
	id := f.payment(t, "")
	f.post(t, stripeBody("evt_early", "succeeded", "pi_order"))
	var calls atomic.Int32
	var available atomic.Bool
	transport := inquiryTransport(t, func(w http.ResponseWriter, _ *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			if available.Load() {
				stripeReply(w, "succeeded", "ch_full")
			} else {
				stripeReply(w, "processing", "ch_full")
			}
		}
	})
	cfg := stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}
	if _, err := assembleStripe(t, f.worker, cfg, stripenotice.Command(payworker.LocalSettlement(), transport)); err == nil {
		t.Fatal("local worker admitted to events")
	}
	f.serve(t, outcome.Settlement(), transport)
	awaitRetry := func(attempt int, reason string) {
		t.Helper()
		pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(SELECT FROM app.webhook_events e
			JOIN app.river_job j ON j.id=e.river_job_id WHERE e.provider_event_id='evt_early' AND e.state='pending'
			AND j.state='retryable' AND j.attempt>=$1 AND j.errors[cardinality(j.errors)]->>'error'=$2)
			AND NOT EXISTS(TABLE app.payment_facts)
			AND NOT EXISTS(SELECT FROM app.river_job WHERE queue='publish')`, attempt, reason)
	}
	retry := func() {
		t.Helper()
		_, err := f.db.Exec(ctx, `UPDATE app.river_job SET state='available',scheduled_at=now()
			WHERE id=(SELECT river_job_id FROM app.webhook_events WHERE provider_event_id='evt_early') AND state='retryable'`)
		check(t, err)
	}
	awaitRetry(1, "payment_unconfirmed")
	var count int
	check(t, f.db.QueryRow(ctx, "SELECT count(*) FROM app.stripe_intents").Scan(&count))
	if count != 0 || calls.Load() != 0 {
		t.Fatal("unbound event queried Stripe or assigned itself an owner")
	}
	f.bind(t, id, "pi_order")
	retry()
	awaitRetry(2, "payment_unconfirmed")
	retry()
	awaitRetry(3, "payment_unconfirmed")
	var deadline time.Time
	check(t, f.db.QueryRow(ctx, `SELECT poll_until FROM app.payments WHERE payment_id=$1 AND status='processing' AND payment_token IS NULL
		AND pay_by<now() AND poll_until>now()+interval '14 minutes' AND river_job_id=12345 AND last_error_code IS NULL`, id).Scan(&deadline))
	f.post(t, stripeBody("evt_processing", "processing", "pi_order"))
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(SELECT FROM app.webhook_events
		WHERE provider_event_id='evt_processing' AND state='completed' AND reference=$1::uuid::text) AND EXISTS(SELECT FROM app.payments
		WHERE payment_id=$1 AND poll_until=$2 AND river_job_id=12345)`, id, deadline)
	settle, err := outcome.NewSettlementRecorder()
	check(t, err)
	result := payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stripe", ProviderChargeID: "ch_full", PollAfter: 45 * time.Second}
	var decision payworker.Decision
	check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
		d, err := payworker.ApplyProviderResultForJobTx(ctx, tx, id, result, settle, 12345, payworker.InquiryAttempt)
		decision = d
		return err
	}))
	if snooze, ok := errors.AsType[*river.JobSnoozeError](decision.JobResult()); !ok || snooze.Duration != 45*time.Second {
		t.Fatal("notification changed the execution worker's polling interval")
	}
	_, err = f.db.Exec(ctx, `ALTER TABLE app.river_job ADD CONSTRAINT unavailable CHECK(queue<>'publish') NOT VALID`)
	check(t, err)
	available.Store(true)
	retry()
	awaitRetry(4, "job_failed")
	_, err = f.db.Exec(ctx, `ALTER TABLE app.river_job DROP CONSTRAINT unavailable`)
	check(t, err)
	retry()
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT (SELECT count(*)=1 FROM app.payment_facts)
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='publish')
		AND EXISTS(SELECT FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
			WHERE e.provider_event_id='evt_early' AND e.state='completed' AND e.outcome='applied' AND j.state='completed')
		AND EXISTS(SELECT FROM app.payments WHERE payment_id=$1 AND status='succeeded' AND poll_until=$2 AND river_job_id=12345)`, id, deadline)
}

func (f *webhookFlow) exhausted(t *testing.T) {
	f.reset(t)
	unavailable := f.payment(t, "pi_outage")
	insufficient := f.payment(t, "pi_empty")
	for _, intent := range []string{"pi_unbound", "pi_outage", "pi_empty"} {
		f.post(t, stripeBody("evt_"+intent, "succeeded", intent))
	}
	_, err := f.db.Exec(t.Context(), `UPDATE app.river_job SET max_attempts=1 WHERE kind='webhook_v1'`)
	check(t, err)
	f.serve(t, payworker.LocalSettlement(), inquiryTransport(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/payment_intents/pi_outage":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/v1/payment_intents/pi_empty":
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_empty","livemode":false,"currency":"usd","amount":1200,"amount_received":1200,"status":"succeeded"}`))
		default:
			t.Errorf("unexpected intent %s", r.URL.Path)
		}
	}))
	pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=3 AND bool_and(e.state='blocked' AND j.state='completed' AND j.attempt=1)
		AND count(*) FILTER(WHERE e.blocked_reason='binding_missing' AND e.reference IS NULL)=1
		AND count(*) FILTER(WHERE e.blocked_reason='status_unavailable' AND e.reference=$1)=1
		AND count(*) FILTER(WHERE e.blocked_reason='status_unconfirmed' AND e.reference=$2)=1
		AND NOT EXISTS(TABLE app.payment_facts)
		FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id`, unavailable, insufficient)
	var inquiries int
	check(t, f.db.QueryRow(t.Context(), `SELECT count(*) FROM app.payments WHERE payment_id IN ($1,$2) AND inquiry_count=1`, unavailable, insufficient).Scan(&inquiries))
	if inquiries != 2 {
		t.Errorf("only %d of 2 unsuccessful bound inquiries recorded", inquiries)
	}
}
