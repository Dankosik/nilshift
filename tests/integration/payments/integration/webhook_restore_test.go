//go:build integration

package integration_test

import (
	"bytes"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/outbox/record"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payments "example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/stripepay"
	"example.com/backend/internal/platform/stripepay/recovery"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/integration/inventory"
	inventoryevents "example.com/backend/tests/integration/inventory/events"
	"example.com/backend/tests/integration/inventory/events/subscriber"
	"example.com/backend/tests/integration/payments/events/outcome"
	"example.com/backend/tests/integration/payments/internal/svc"
)

func TestStripeIndependentRestore(t *testing.T) {
	ctx := t.Context()
	f := stripeWebhook(t, true)
	service, err := svc.NewStripe(f.app, f.source.AccountID)
	check(t, err)
	check(t, service.CheckSchema(ctx))
	check(t, service.CheckAccess(ctx))
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	key := uuid.New().String()
	request := svc.StartRequest{
		ReservationID: uuid.New().String(), OrderID: uuid.New().String(),
		AmountMinor: 1200, Currency: "USD", PaymentToken: "tok_stripe_visa",
	}
	saved, _, err := service.StartPayment(ctx, actor, key, request)
	check(t, err)
	id := saved.PaymentID
	check(t, postgres.Transact(ctx, f.worker, func(tx pgx.Tx) error {
		return stripepay.BindTx(ctx, tx, f.source, id, "pi_restore")
	}))
	_, err = f.db.Exec(ctx, `WITH authorized AS (
		INSERT INTO app.stripe_dispatch(payment_id,confirm_authorized_at) VALUES ($1,now())),
		expired AS (
		UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE kind='stripe_settle_v1' RETURNING id)
		UPDATE app.payments SET status='uncertain', uncertain_since=now(), dispatch_count=1,
			pay_by=clock_timestamp(), river_job_id=expired.id FROM expired WHERE payment_id=$1`, id)
	check(t, err)
	gap := ingest.Gap{SourceID: f.source.ID(), Start: time.Now()}
	before := f.cluster.Snapshot(t, "paystripe")

	settle, err := outcome.NewSettlementRecorder()
	check(t, err)
	apply := func(pool *pgxpool.Pool) payworker.Decision {
		t.Helper()
		var result payworker.Decision
		check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			var err error
			result, err = payworker.ApplyInquiryTx(ctx, tx, id, payworker.ChargeResult{
				Status: payworker.StatusSucceeded, ProviderName: "stripe", ProviderChargeID: "ch_restore",
			}, settle)
			return err
		}))
		return result
	}
	decision := apply(f.worker)
	original := restoredPublication(t, f.db, id)
	if decision.Kind != payworker.DecisionApplied || decision.EventID != original.EventID {
		t.Fatalf("first decision: %+v", decision)
	}
	compareInventory := preserveInventory(t, f, actor, saved, original)
	after := f.cluster.Snapshot(t, "paystripe")
	gap.End = time.Now()
	f.server.Close()
	f.intake.Close()
	f.app.Close()
	f.worker.Close()
	check(t, f.db.Close(ctx))

	before()
	fenced := openWorkerPool(t, "paystripe", f.cluster.Config("paystripe_worker"))
	_, err = recovery.Enqueue(ctx, fenced, f.source.AccountID, gap, id)
	if !errors.Is(err, ingest.ErrRestore) {
		t.Fatalf("reopened payment with missing decision: %v", err)
	}
	t.Logf("owner=Payments unresolved payment=%s surviving_inventory_event=%s publication=fenced %v", id, original.EventID, err)
	fenced.Close()
	db := connectAdmin(t, ctx, f.cluster.AdminDSN("paystripe"))
	var stopped bool
	check(t, db.QueryRow(ctx, `SELECT status='uncertain' AND outcome_event_id IS NULL
		AND NOT EXISTS(TABLE app.payment_facts)
		AND (SELECT count(*)=1 AND bool_and(state='cancelled') FROM app.river_job)
		FROM app.payments WHERE payment_id=$1`, id).Scan(&stopped))
	if !stopped {
		t.Fatal("rolled-back payment issued replacement work")
	}
	compareInventory(original)
	check(t, db.Close(ctx))

	after()
	opts := payments.StripeEventsMigrations()
	opts.Config = f.cluster.Config("paystripe_migrator")
	_, err = migrate.Run(ctx, opts)
	check(t, err)
	db = connectAdmin(t, ctx, f.cluster.AdminDSN("paystripe"))
	restored := restoredPublication(t, db, id)
	if restored.EventID != original.EventID || restored.Stream != original.Stream || !bytes.Equal(restored.Data, original.Data) {
		t.Fatal("restored publication changed identity or content")
	}
	compareInventory(restored)
	worker := openWorkerPool(t, "paystripe", f.cluster.Config("paystripe_worker"))
	binding, err := stripepay.ByPayment(ctx, worker, f.source, id)
	check(t, err)
	if binding.IntentID != "pi_restore" {
		t.Fatal("lost original Stripe binding")
	}
	gap.HistoryVerified = true
	if _, err := recovery.Enqueue(ctx, worker, f.source.AccountID, gap, id); !errors.Is(err, payworker.ErrRejected) {
		t.Fatalf("terminal payment reopened: %v", err)
	}
	service, err = svc.NewStripe(openPool(t, "paystripe", f.cluster.Config("paystripe_app")), f.source.AccountID)
	check(t, err)
	check(t, service.CheckSchema(ctx))
	check(t, service.CheckAccess(ctx))
	if replay, status, err := service.StartPayment(ctx, actor, key, request); err != nil || status != idempotency.OutcomeReplayed || replay != saved {
		t.Fatalf("lost payment receipt: %s %v", status, err)
	}
	if got := apply(worker); got.Kind != payworker.DecisionAlreadyApplied || got.EventID != original.EventID {
		t.Fatalf("replaced downstream decision: %+v", got)
	}
	compareInventory(restoredPublication(t, db, id))
}

func restoredPublication(t *testing.T, db *pgx.Conn, payment string) outbox.PublishEvent {
	t.Helper()
	var pub outbox.PublishEvent
	check(t, db.QueryRow(t.Context(), `SELECT j.args FROM app.payments p
		JOIN app.payment_facts f ON p.payment_id=f.payment_id AND p.outcome_event_id=f.event_id
		JOIN app.river_job j ON j.args->>'event_id'=f.event_id::text AND j.kind='publish_event'
		WHERE p.payment_id=$1 AND p.status='succeeded' AND f.provider_charge_id='ch_restore'
			AND (SELECT count(*)=1 FROM app.payment_facts)
			AND (SELECT count(*)=1 FROM app.river_job WHERE kind='publish_event')`, payment).Scan(&pub))
	return pub
}

func preserveInventory(t *testing.T, f *webhookFlow, actor svc.Actor, payment payenqueue.Accepted, pub outbox.PublishEvent) func(outbox.PublishEvent) {
	t.Helper()
	ctx := t.Context()
	c := f.cluster
	c.Prepare(t, "inventory", "app,worker")
	_, err := migrate.Run(ctx, migrate.Options{
		Owner: "inventory", Roles: []string{"app", "worker"}, Base: inventory.Migrations(),
		Extra:  []migrate.Input{{FS: inventoryevents.MigrationsFS, VerifySQL: inventoryevents.VerifySQL}},
		Config: c.Config("inventory_migrator"),
	})
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("inventory"))
	_, err = db.Exec(ctx, `WITH item AS (
		INSERT INTO app.stock_item VALUES ($1,'restore',0) RETURNING tenant_id,sku)
		INSERT INTO app.stock_reservation (tenant_id,reservation_id,order_id,principal_id,request_key,sku,quantity)
		SELECT tenant_id,$2,$3,$4,gen_random_uuid(),sku,1 FROM item`, actor.TenantID, payment.ReservationID, payment.OrderID, actor.PrincipalID)
	check(t, err)
	pool := openWorkerPool(t, "inventory", c.Config("inventory_worker"))
	apply, err := subscriber.NewConsumerApply(subscriber.LogicalConsumer)
	check(t, err)
	d := inbox.Delivery{LogicalConsumer: subscriber.LogicalConsumer, Stream: subscriber.Stream, Generation: "restore", Sequence: 1}
	d.Message, err = broker.Message(pub)
	check(t, err)
	check(t, inbox.Process(ctx, pool, d, apply))
	match, err := subscriber.NewMatch(subscriber.ServicePrincipal(subscriber.LogicalConsumer))
	check(t, err)
	return func(candidate outbox.PublishEvent) {
		t.Helper()
		msg, err := broker.Message(candidate)
		check(t, err)
		d.Message = msg
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			found, err := match(ctx, tx, d)
			if err == nil && !found {
				return errors.New("missing surviving Inventory receipt or reservation decision")
			}
			return err
		}))
	}
}
