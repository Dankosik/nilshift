//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/stripepay"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func (f *webhookFlow) loseReply(t *testing.T, body string) {
	t.Helper()
	var committed atomic.Bool
	lost := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		w := httptest.NewRecorder()
		f.server.Config.Handler.ServeHTTP(w, r)
		committed.Store(w.Code == http.StatusOK)
		panic(http.ErrAbortHandler)
	}))
	req := stripeRequest(t, lost, http.MethodPost, "/webhooks/stripe", body, webhookSecret, time.Now().Add(-time.Minute))
	resp, err := lost.Client().Do(req)
	lost.Close()
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected a lost webhook acknowledgement")
	}
	if !committed.Load() {
		t.Fatal("connection lost before intake accepted the event")
	}
}

func heldInquiry(t *testing.T) (http.RoundTripper, func(), func()) {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	var first sync.Once
	transport := inquiryTransport(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/payment_intents/pi_order" {
			t.Errorf("wrong target %s", r.URL.Path)
		}
		first.Do(func() {
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		})
		stripeReply(w, "succeeded", "ch_full")
	})
	t.Cleanup(resume)
	return transport, func() {
		t.Helper()
		select {
		case <-started:
		case <-time.After(15 * time.Second):
			t.Fatal("Stripe inquiry did not start")
		}
	}, resume
}

func (f *webhookFlow) reconcile(t *testing.T, publish payworker.SettlementPlan, transport http.RoundTripper) {
	t.Helper()
	ctx := t.Context()
	pool := openWorkerPool(t, "paystripe", f.cluster.Config("paystripe_worker"))
	registry, err := assembleStripe(t, pool, stripepay.ReconcileConfig{AccountID: f.source.AccountID, ReadKeyFile: f.readKey}, stripepay.ReconcileCommand(publish, transport))
	check(t, err)
	done, wait, _ := startBackground(t, ctx, func(ctx context.Context) error { return jobs.Run(ctx, pool, registry) })
	awaitSQLOrDone(t, ctx, f.db, done, wait, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS(
		SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='completed')`)
}

func (f *webhookFlow) reset(t *testing.T) {
	t.Helper()
	_, err := f.db.Exec(t.Context(), "TRUNCATE app.webhook_events,app.payments,app.river_job CASCADE")
	check(t, err)
}

func TestStripeReconciliationRechecksBinding(t *testing.T) {
	f := stripeWebhook(t, false)
	ctx := t.Context()
	transport, started, resume := heldInquiry(t)
	f.reconcile(t, payworker.LocalSettlement(), transport)
	id := f.payment(t, "pi_order")
	var jobID int64
	check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
		if _, err := payenqueue.RequestReconciliationTx(ctx, tx, ""); !errors.Is(err, payenqueue.ErrInvalid) {
			return errors.New("empty payment ID scheduled a scan")
		}
		var err error
		jobID, err = payenqueue.RequestReconciliationTx(ctx, tx, id)
		return err
	}))
	started()
	_, err := f.db.Exec(ctx, "UPDATE app.stripe_intents SET intent_id='pi_repaired' WHERE payment_id=$1", id)
	check(t, err)
	resume()
	pgtest.AwaitSQL(t, f.db, 10*time.Second, 10*time.Millisecond, "SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1", jobID)
	var held bool
	check(t, f.db.QueryRow(ctx, `SELECT p.status='uncertain' AND p.last_error_code='payment_review'
	AND NOT EXISTS(TABLE app.payment_facts) AND j.state='cancelled'
	FROM app.payments p CROSS JOIN app.river_job j WHERE p.payment_id=$1 AND j.id=$2`, id, jobID).Scan(&held))
	if !held {
		t.Fatal("applied proof read before binding repair")
	}
}

func (f *webhookFlow) changedAmountDuringInquiry(t *testing.T) {
	f.reset(t)
	ctx := t.Context()
	id := f.payment(t, "pi_order")
	transport, started, resume := heldInquiry(t)
	f.serve(t, payworker.LocalSettlement(), transport)
	f.post(t, stripeBody("evt_price", "succeeded", "pi_order"))
	started()

	tx, err := f.db.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "UPDATE app.payments SET amount_minor=1500 WHERE payment_id=$1", id)
	check(t, err)
	resume()
	pgtest.AwaitSQL(t, f.db, 4*time.Second, 10*time.Millisecond,
		"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid)))")
	check(t, tx.Commit(ctx))

	pgtest.AwaitSQL(t, f.db, 10*time.Second, 10*time.Millisecond,
		"SELECT state<>'pending' FROM app.webhook_events WHERE provider_event_id='evt_price'")
	var reason, status string
	var settled bool
	check(t, f.db.QueryRow(ctx, `SELECT COALESCE(e.blocked_reason,''), p.status, EXISTS(TABLE app.payment_facts)
		FROM app.webhook_events e CROSS JOIN app.payments p WHERE e.provider_event_id='evt_price' AND p.payment_id=$1`,
		id).Scan(&reason, &status, &settled))
	if reason != "binding_changed" || status != "uncertain" || settled {
		t.Fatalf("payment changed from 1200 to 1500 during inquiry: blocked_reason=%q status=%s settled=%t", reason, status, settled)
	}
}

func TestStripeNoticeSettlement(t *testing.T) {
	for mode, publish := range map[string]payworker.SettlementPlan{"local": payworker.LocalSettlement(), "events": outcome.Settlement()} {
		t.Run(mode, func(t *testing.T) {
			events := mode == "events"
			f := stripeWebhook(t, events)
			if !events {
				t.Run("changed_amount_during_inquiry", f.changedAmountDuringInquiry)
				t.Run("conflict_during_inquiry", f.conflictDuringInquiry)
				t.Run("conflict_after_settlement", f.conflictAfterSettlement)
				t.Run("exhausted", f.exhausted)
			} else {
				t.Run("recover_pending", f.recoverPending)
			}
			for _, winner := range []string{"notice", "reconcile"} {
				t.Run(winner, func(t *testing.T) {
					ctx := t.Context()
					f.reset(t)
					incoming, started, release := heldInquiry(t)
					background, checking, finish := heldInquiry(t)
					_, err := f.db.Exec(ctx, `CREATE TABLE IF NOT EXISTS app.pickups (
						event_id uuid PRIMARY KEY REFERENCES app.payment_facts(event_id), reservation_id uuid NOT NULL);
						GRANT INSERT ON app.pickups TO paystripe_worker`)
					check(t, err)
					plan := publish
					plan.AfterSettlementRecordedTx = func(ctx context.Context, tx pgx.Tx, o payworker.Outcome) error {
						_, err := tx.Exec(ctx, "INSERT INTO app.pickups VALUES ($1,$2)", o.EventID, o.ReservationID)
						return err
					}
					f.serve(t, plan, incoming)
					f.reconcile(t, plan, background)
					id := f.payment(t, "pi_order")
					_, err = f.db.Exec(ctx, `UPDATE app.payments SET status='processing',provider_name='stripe',provider_charge_id='ch_full',
						poll_until=now()+interval '1 minute' WHERE payment_id=$1`, id)
					check(t, err)
					body := stripeBody("evt_initial", "succeeded", "pi_order")
					f.loseReply(t, body)
					var jobID, reconcileID int64
					check(t, f.db.QueryRow(ctx, `SELECT j.id FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
						WHERE e.state='pending' AND j.kind='webhook_v1' AND j.attempt<=1`).Scan(&jobID))
					check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
						var err error
						reconcileID, err = payenqueue.RequestReconciliationTx(ctx, tx, id)
						return err
					}))
					started()
					checking()
					f.post(t, body)
					expected := "applied"
					if winner == "notice" {
						release()
					} else {
						expected = "already_applied"
						finish()
					}
					pgtest.AwaitSQL(t, f.db, 10*time.Second, 10*time.Millisecond, "SELECT EXISTS(SELECT FROM app.payment_facts WHERE payment_id=$1)", id)
					release()
					finish()
					pgtest.AwaitSQL(t, f.db, 10*time.Second, 10*time.Millisecond, `SELECT EXISTS(SELECT FROM app.river_job WHERE id=$1 AND attempt=1 AND state='completed')
						AND EXISTS(SELECT FROM app.river_job WHERE id=$2 AND kind='payment_reconcile_v1' AND state='completed')`, jobID, reconcileID)
					f.post(t, stripeBody("evt_late", "processing", "pi_order"))
					pgtest.AwaitSQL(t, f.db, 10*time.Second, 10*time.Millisecond, `SELECT EXISTS (SELECT FROM app.webhook_events WHERE provider_event_id='evt_late' AND outcome='stale')`)
					var valid bool
					check(t, f.db.QueryRow(ctx, `SELECT (SELECT count(*)=2 AND bool_and(e.state='completed' AND j.state='completed'
						AND e.reference=fact.event_id::text AND (j.id<>$2 OR e.outcome=$3))
						FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id)
						AND (SELECT count(*)=2 FROM app.river_job WHERE kind='webhook_v1')
						AND (SELECT count(*)=$4 FROM app.river_job WHERE queue='publish')
						AND EXISTS(SELECT FROM app.pickups WHERE event_id=fact.event_id AND reservation_id=p.reservation_id)
						AND (SELECT count(*)=1 FROM app.payment_facts) AND p.dispatch_count=1 AND p.river_job_id=12345
						AND p.status='succeeded' AND fact.evidence_source='provider_inquiry' AND fact.provider_charge_id='ch_full'
						FROM app.payments p JOIN app.payment_facts fact USING(payment_id) WHERE p.payment_id=$1`, id, jobID, expected, map[bool]int{false: 0, true: 1}[events]).Scan(&valid))
					if !valid {
						t.Fatal("replay, reconciliation and late processing did not converge on the first settlement")
					}
				})
			}
		})
	}
}
