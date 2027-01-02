//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/payments/stripe/stripenotice"
	"example.com/backend/internal/platform/payments/stripe/stripepay"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/tests/fixtures/pgtest"
)

func testStripeRedrive(t *testing.T, cluster *pgtest.Cluster) {
	f := stripeWebhook(t, cluster, false)
	ctx := t.Context()
	id := f.payment(t, "pi_order")
	op := f.cluster.WebhookOperator(t, f.db, f.source.ID())
	exec := func(sql string) { t.Helper(); _, err := f.db.Exec(ctx, sql); check(t, err) }
	var elevated bool
	check(t, op.QueryRow(ctx, `SELECT has_any_column_privilege('app.payment_disputes','INSERT')
        OR has_any_column_privilege('app.payments','UPDATE')`).Scan(&elevated))
	if elevated {
		t.Fatal("operator can change payment evidence")
	}
	for _, event := range []string{"evt_match", "evt_missing_fact", "evt_incomplete", "evt_dispute", "evt_after_dispute"} {
		f.post(t, stripeBody(event, "succeeded", "pi_order"))
	}
	exec(`UPDATE app.river_job SET max_attempts=1 WHERE kind='webhook_v1';
 CREATE FUNCTION app.refuse_fact() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'fact unavailable'; END $$;
 CREATE TRIGGER refuse_fact BEFORE INSERT ON app.payment_facts FOR EACH ROW EXECUTE FUNCTION app.refuse_fact()`)
	transport := inquiryTransport(t, func(w http.ResponseWriter, _ *http.Request) { stripeReply(w, "succeeded", "ch_full") })
	registry, err := assembleStripe(t, f.worker, stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}, stripenotice.Command(payworker.LocalSettlement(), transport))
	check(t, err)
	done, wait, stop := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, f.worker, registry) })
	awaitSQLOrDone(t, ctx, f.db, done, wait, 20*time.Second, 25*time.Millisecond, `SELECT count(*)=5 AND bool_and(e.state='pending' AND j.attempt=j.max_attempts AND j.state='discarded')
 FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id`)
	exec("DROP TRIGGER refuse_fact ON app.payment_facts; DROP FUNCTION app.refuse_fact()")
	f.post(t, stripeBody("evt_second", "succeeded", "pi_order"))
	awaitSQLOrDone(t, ctx, f.db, done, wait, 20*time.Second, 25*time.Millisecond, `SELECT EXISTS(
 SELECT FROM app.webhook_events WHERE provider_event_id='evt_second' AND outcome='applied')`)
	check(t, stop())
	for _, tc := range []struct{ event, charge, want string }{
		{"evt_match", "ch_full", "already_applied"},
		{"evt_missing_fact", "ch_full", "status_unconfirmed"},
		{"evt_incomplete", "", "status_unconfirmed"},
		{"evt_dispute", "ch_other", "payment_dispute"},
		{"evt_after_dispute", "ch_full", "payment_dispute"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			command := ingest.Review{OperationID: uuid.NewV7().String(), EvidenceID: uuid.NewV7().String(), Action: ingest.Retry}
			check(t, f.db.QueryRow(ctx, "SELECT id FROM app.webhook_events WHERE provider_event_id=$1", tc.event).Scan(&command.ReceiptID))
			wrong := f.source
			wrong.AccountID = "acct_other"
			if _, err := ingest.Redrive(ctx, op, wrong.ID(), command); !errors.Is(err, ingest.ErrReview) {
				t.Fatalf("wrong account: %v", err)
			}
			got, err := ingest.Redrive(ctx, op, f.source.ID(), command)
			check(t, err)
			if got.Decision != "retried" {
				t.Fatalf("unexpected recovery %v", got)
			}
			if tc.event == "evt_missing_fact" {
				exec("UPDATE app.payment_facts SET provider_charge_id='ch_mismatch'")
				defer exec("UPDATE app.payment_facts SET provider_charge_id='ch_full'")
			}
			f.serve(t, payworker.LocalSettlement(), inquiryTransport(t, func(w http.ResponseWriter, _ *http.Request) {
				stripeReply(w, "succeeded", tc.charge)
			}))
			pgtest.AwaitSQL(t, f.db, 15*time.Second, 25*time.Millisecond, `SELECT j.state='completed' AND j.id=$2
				FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id WHERE e.id=$1`, command.ReceiptID, got.RiverJobID)
			var result string
			check(t, f.db.QueryRow(ctx, "SELECT coalesce(outcome,blocked_reason) FROM app.webhook_events WHERE id=$1", command.ReceiptID).Scan(&result))
			if result != tc.want {
				t.Fatalf("worker returned %s, expected %s", result, tc.want)
			}
		})
	}
	var ok bool
	check(t, f.db.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(f.provider_charge_id='ch_full' AND f.outcome='succeeded'
 AND f.event_id::text=e.reference AND e.outcome='already_applied' AND e.state='completed')
 AND (SELECT count(*) FROM app.payment_disputes WHERE payment_id=$1 AND provider_charge_id='ch_other')=1
 AND (SELECT count(*) FROM app.webhook_events WHERE state='blocked')=4
 AND (SELECT count(*) FROM app.river_job WHERE kind='webhook_v1' AND state='completed')=6
 FROM app.payment_facts f CROSS JOIN app.webhook_events e WHERE f.payment_id=$1 AND e.provider_event_id='evt_match'`, id).Scan(&ok))
	if !ok {
		t.Fatal("failed to preserve payment, dispute or worker decisions")
	}
}
