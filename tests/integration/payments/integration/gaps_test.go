//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/stripe/pay"
	"example.com/backend/internal/platform/payments/stripe/recovery"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func TestStripeGap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := stripeWebhook(t, true)
	reader := pgtest.DiagnosticReader(t, f.db, "tests/diagnostics/sql/payments_saga.sql")
	id := uuid.NewV7().String()
	_, err := f.db.Exec(ctx, `INSERT INTO app.payments
		(payment_id,tenant_id,principal_id,reservation_id,order_id,amount_minor,currency,stripe_account,
			pay_by,poll_until,status,dispatch_count,provider_name,provider_charge_id)
		VALUES ($1,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1200,'USD',$2,
			now()-interval '10 minutes',now()+interval '5 minutes','processing',1,'stripe','ch_gap')`, id, f.source.AccountID)
	check(t, err)
	check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
		return stripepay.BindTx(ctx, tx, f.source, id, "pi_gap")
	}))
	g := ingest.Gap{SourceID: f.source.ID(), Start: time.Now().Add(-time.Hour), End: time.Now().Add(time.Minute), HistoryVerified: true}
	enqueue := func() (int64, error) {
		return recovery.Enqueue(ctx, f.worker, f.source.AccountID, g, id)
	}
	if _, err := enqueue(); err == nil {
		t.Fatal("gap took over before polling expired")
	}
	_, err = f.db.Exec(ctx, `UPDATE app.payments SET poll_until=now()-interval '1 minute' WHERE payment_id=$1`, id)
	check(t, err)
	g.HistoryVerified = false
	if _, err := enqueue(); !errors.Is(err, ingest.ErrRestore) {
		t.Fatalf("restore permitted ordinary recovery: %v", err)
	}
	g.HistoryVerified = true
	other := f.source
	other.AccountID = "acct_other"
	wrong := g
	wrong.SourceID = other.ID()
	if _, err := recovery.Enqueue(ctx, f.worker, other.AccountID, wrong, id); err == nil {
		t.Fatal("admitted a different account")
	}
	var ok bool
	check(t, f.db.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.river_job) AND NOT EXISTS(TABLE app.payment_facts)`).Scan(&ok))
	if !ok {
		t.Fatal("unverified gap created work")
	}
	lateJob := queueBeforeProcessing(t, f, g)
	var reads atomic.Int32
	transport := stripeTransport(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method != http.MethodGet:
			t.Error("attempted a Stripe mutation")
			w.WriteHeader(http.StatusBadRequest)
		case r.URL.Path == "/v1/account":
			_, _ = w.Write([]byte(`{"object":"account","id":"acct_shop"}`))
		case r.URL.Path == "/v1/payment_intents/pi_gap":
			if reads.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"object":"payment_intent","id":"pi_gap","livemode":false,"currency":"usd",
				"amount":1200,"amount_received":1200,"status":"succeeded","latest_charge":"ch_gap"}`))
		default:
			t.Error("unexpected Stripe target")
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	registry, err := assembleStripe(t, f.worker, stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}, stripepay.ReconcileCommand(outcome.Settlement(), transport))
	check(t, err)
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, registry) })
	awaitSQLOrDone(t, ctx, f.db, done, runErr, 15*time.Second, 25*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, lateJob)
	check(t, f.db.QueryRow(ctx, `SELECT p.status='processing' AND p.last_error_code IS NULL AND p.poll_until>now() AND p.inquiry_count=1
		FROM app.payments p JOIN app.river_job j ON j.args->>'payment_id'=p.payment_id::text WHERE j.id=$1`, lateJob).Scan(&ok))
	if !ok {
		t.Fatal("queued gap interrupted a newly confirmed processing window")
	}
	awaitSQLOrDone(t, ctx, reader, done, runErr, 15*time.Second, 25*time.Millisecond, `SELECT needs_review AND dispatch_count=1
		AND fact_event_id IS NULL AND outbox_job_id IS NULL FROM diagnostics.payments_saga WHERE payment_id=$1`, id)
	awaitSQLOrDone(t, ctx, f.db, done, runErr, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='cancelled')`)
	jobID, err := enqueue()
	check(t, err)
	awaitSQLOrDone(t, ctx, f.db, done, runErr, 15*time.Second, 25*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, jobID)
	check(t, stop())
	check(t, reader.QueryRow(ctx, `SELECT status='succeeded' AND dispatch_count=1 AND fact_evidence_source='provider_inquiry'
		AND fact_event_id=outcome_event_id AND outbox_job_id IS NOT NULL FROM diagnostics.payments_saga WHERE payment_id=$1`, id).Scan(&ok))
	if !ok || reads.Load() != 2 {
		t.Fatal("recovered payment lacks a verified outcome")
	}
	if _, err := enqueue(); err == nil {
		t.Fatal("final payment reopened")
	}
	check(t, f.db.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.webhook_events) AND (SELECT count(*) FROM app.payment_facts)=1
		AND (SELECT count(*) FROM app.river_job WHERE kind='publish_event')=1`).Scan(&ok))
	if !ok {
		t.Fatal("recovery invented a receipt or duplicated the effect")
	}
}

func queueBeforeProcessing(t *testing.T, f *webhookFlow, g ingest.Gap) int64 {
	t.Helper()
	ctx := t.Context()
	id := uuid.NewV7().String()
	_, err := f.db.Exec(ctx, `INSERT INTO app.payments
		(payment_id,tenant_id,principal_id,reservation_id,order_id,amount_minor,currency,stripe_account,
			pay_by,status,dispatch_count,uncertain_since)
		VALUES ($1,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1200,'USD',$2,
			now()-interval '10 minutes','uncertain',1,now()-interval '15 minutes')`, id, f.source.AccountID)
	check(t, err)
	check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
		return stripepay.BindTx(ctx, tx, f.source, id, "pi_late")
	}))
	job, err := recovery.Enqueue(ctx, f.worker, f.source.AccountID, g, id)
	check(t, err)
	publish, err := outcome.NewSettlementRecorder()
	check(t, err)
	check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
		_, err := payworker.ApplyInquiryTx(ctx, tx, id, payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stripe", ProviderChargeID: "ch_late"}, publish)
		return err
	}))
	return job
}
