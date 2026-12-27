//go:build integration

package adoption_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payments "example.com/backend/internal/platform/paymentschema"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

type rentalGateway struct {
	ready  chan struct{}
	resume chan struct{}
}

func (g rentalGateway) Charge(ctx context.Context, req payworker.ChargeRequest) (payworker.ChargeResult, error) {
	select {
	case g.ready <- struct{}{}:
	case <-ctx.Done():
		return payworker.ChargeResult{}, ctx.Err()
	}
	select {
	case <-g.resume:
		return payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "rental", ProviderChargeID: "paid_" + req.PaymentID}, nil
	case <-ctx.Done():
		return payworker.ChargeResult{}, ctx.Err()
	}
}

func (rentalGateway) Status(context.Context, string) (payworker.ChargeResult, bool, error) {
	return payworker.ChargeResult{Status: payworker.StatusInsufficient}, true, nil
}

func TestRentalLateDispatch(t *testing.T) {
	t.Run("local", func(t *testing.T) { exerciseRental(t, false) })
	t.Run("events", func(t *testing.T) { exerciseRental(t, true) })
}

func exerciseRental(t *testing.T, events bool) {
	t.Helper()
	ctx, finish := context.WithTimeout(t.Context(), 30*time.Second)
	defer finish()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := payments.LocalMigrations()
	if events {
		opts = payments.EventsMigrations()
	}
	opts.Config = c.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := adoptionAdmin(t, c, "payments")
	api, err := postgres.NewPool(ctx, "payments", c.Config("payments_app"))
	check(t, err)
	defer api.Close()
	worker, err := postgres.NewWorkerPool(ctx, "payments", c.Config("payments_worker"))
	check(t, err)
	defer worker.Close()
	client, err := enqueue.NewInserter()
	check(t, err)
	order := payenqueue.Spec{
		PaymentID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), ReservationID: uuid.NewV7().String(),
		TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(), AmountMinor: 1800, Currency: "EUR", PaymentToken: "rental", PayBy: time.Now().Add(time.Hour),
	}
	rejected := order
	rejected.PaymentID, rejected.ReservationID, rejected.OrderID = uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	gateway := rentalGateway{ready: make(chan struct{}, 1), resume: make(chan struct{})}
	publication := payworker.Publication{Stream: "RENTALS", Encode: func(o payworker.Outcome) (event.Message, error) {
		binding := event.Binding{Subject: "rentals.paid.v1", Source: "urn:rental:charges", Type: "rental.paid.v1", Schema: "urn:rental:paid:v1"}
		return binding.Encode(o.EventID, o.ReservationID, 1, o.DecidedAt, []byte(o.PaymentID))
	}}
	_, err = db.Exec(ctx, `CREATE TABLE app.rental_ready(reservation_id uuid PRIMARY KEY,event_id uuid NOT NULL REFERENCES app.payment_facts(event_id));
	GRANT INSERT ON app.rental_ready TO payments_worker`)
	check(t, err)
	failedHook := make(chan struct{})
	profile := payworker.Profile{Provider: gateway, AfterSettlementRecordedTx: func(ctx context.Context, tx pgx.Tx, o payworker.Outcome) error {
		if o.Status != payworker.StatusSucceeded {
			return nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO app.rental_ready VALUES ($1,$2)`, o.ReservationID, o.EventID); err != nil {
			return err
		}
		if o.ReservationID == rejected.ReservationID {
			close(failedHook)
			return errors.New("rental unavailable")
		}
		return nil
	}}
	publications := 0
	if events {
		publications = 1
		profile.Settlement = payworker.EventsSettlement(publication)
	}
	r, err := payworker.Register(ctx, worker, 2, profile)
	check(t, err)
	start := func(reg *jobs.Registry) func() {
		run, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- jobs.Run(run, worker, reg) }()
		stop := sync.OnceValue(func() error { cancel(); return <-done })
		return func() { check(t, stop()) }
	}
	stop := start(r)
	defer stop()
	pgtest.AwaitSQL(t, db, 10*time.Second, 10*time.Millisecond, `SELECT EXISTS(SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='completed')`)
	check(t, postgres.Transact(ctx, api, func(tx pgx.Tx) error {
		_, err := payenqueue.StartTx(ctx, tx, client, order)
		return err
	}))
	select {
	case <-gateway.ready:
	case <-time.After(10 * time.Second):
		t.Fatal("sender never obtained permission")
	}
	_, err = db.Exec(ctx, "UPDATE app.payments SET pay_by=clock_timestamp() WHERE payment_id=$1", order.PaymentID)
	check(t, err)
	var contender int64
	check(t, postgres.Transact(ctx, api, func(tx pgx.Tx) error {
		result, err := client.InsertTx(ctx, tx, payenqueue.Args{PaymentID: order.PaymentID}, &river.InsertOpts{MaxAttempts: 1})
		if err == nil {
			contender = result.Job.ID
		}
		return err
	}))
	pgtest.AwaitSQL(t, db, 4*time.Second, 10*time.Millisecond, "SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1", contender)
	var held bool
	check(t, db.QueryRow(ctx, `SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=1
 AND NOT EXISTS (SELECT FROM app.payment_facts WHERE payment_id=$1) FROM app.payments WHERE payment_id=$1`, order.PaymentID).Scan(&held))
	current, err := paymentstate.Current(ctx, api, order.PaymentID, order.TenantID, order.PrincipalID)
	check(t, err)
	if current.OwnerStatus() != "processing" || current.AmountMinor != 1800 || current.Currency != "EUR" || current.ReservationID != order.ReservationID {
		t.Fatal("owner lost the pending rental")
	}
	if _, err := paymentstate.Current(ctx, api, order.PaymentID, order.TenantID, uuid.NewV7().String()); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("another principal read a payment: %v", err)
	}
	close(gateway.resume)
	if !held {
		t.Fatal("reservation released while the first sender could still charge")
	}
	pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT count(*)=1 AND bool_and(outcome='succeeded' AND reservation_id=$2)
 FROM app.payment_facts JOIN app.rental_ready USING(event_id,reservation_id) WHERE payment_id=$1`, order.PaymentID, order.ReservationID)
	check(t, postgres.Transact(ctx, api, func(tx pgx.Tx) error {
		_, err := payenqueue.StartTx(ctx, tx, client, rejected)
		return err
	}))
	select {
	case <-failedHook:
	case <-ctx.Done():
		t.Fatal("product consequence never reached its rollback point")
	}
	pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.payments p JOIN app.river_job j ON p.river_job_id=j.id
		WHERE p.payment_id=$1 AND p.status='uncertain' AND p.dispatch_count=1
		AND p.outcome_event_id IS NULL AND cardinality(j.errors)>0
		AND NOT EXISTS (SELECT FROM app.rental_ready WHERE reservation_id=p.reservation_id)
		AND NOT EXISTS (SELECT FROM app.payment_facts WHERE payment_id=p.payment_id)
		AND (SELECT count(*) FROM app.river_job WHERE kind='publish_event_v1')=$2)`, rejected.PaymentID, publications)
	if !events {
		return
	}
	stop()
	next, err := payworker.EventsWorker(ctx, worker, 1, gateway, publication)
	check(t, err)
	stopNext := start(next)
	defer stopNext()
	pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT count(*)>=2 AND
	 (SELECT count(*)=1 AND bool_and(state='available' AND attempt=0 AND args->>'destination'='RENTALS')
	 FROM app.river_job WHERE kind='publish_event_v1') FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='completed'`)
}
