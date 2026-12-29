//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/integration/inventory/events/subscriber"
	"example.com/backend/tests/integration/inventory/internal/stock"
)

func TestInventorySubscriberReadiness(t *testing.T) {
	e := newSagaEnv(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	probes := make(chan func(context.Context) bool, 1)
	spec := runner.Subscriber{
		Owner: "inventory", ServiceName: "inventory-subscriber",
		Stream: subscriber.Stream, Subject: string(subscriber.PaymentOutcome),
		CheckAccess: subscriber.CheckStockAccess, Apply: subscriber.NewConsumerApply,
		BeforeIntake: func(_ context.Context, ready func(context.Context) bool) error {
			probes <- ready
			return nil
		},
	}
	cfg := runner.Config{
		Postgres: e.cluster.Config("inventory_worker"), JetStream: e.brk.Config(broker.Subscriber),
		LogicalConsumer: subscriber.LogicalConsumer, Durable: subscriber.DefaultDurable, Generation: "g1",
	}
	done := make(chan error, 1)
	go func() { done <- spec.Run(ctx, cfg) }()
	var ready func(context.Context) bool
	select {
	case err := <-done:
		t.Fatalf("subscriber exited before preparation: %v", err)
	case ready = <-probes:
	}
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	_, err := backoff.Retry(ctx, func() (bool, error) {
		if ready(ctx) {
			return true, nil
		}
		return false, errors.New("waiting for inventory subscriber")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	assertSignal(t, e.invAdmin, "SELECT NOT has_table_privilege('inventory_worker', 'app.stock_reservation', 'INSERT')")
	for _, privilege := range []string{
		"UPDATE (available) ON app.stock_item",
		"INSERT (reason) ON app.stock_reservation_decision",
	} {
		if _, err := e.invAdmin.Exec(ctx, "REVOKE "+privilege+" FROM inventory_worker"); err != nil {
			t.Fatal(err)
		}
		if ready(ctx) {
			t.Fatalf("ready without %s", privilege)
		}
		if _, err := e.invAdmin.Exec(ctx, "GRANT "+privilege+" TO inventory_worker"); err != nil {
			t.Fatal(err)
		}
		if !ready(ctx) {
			t.Fatalf("not ready after restoring %s", privilege)
		}
	}
	reservation, payment, eventID, seq := e.publishMissedRelease(t, ctx, "readiness")
	info := e.waitConsumerIdle(t, ctx, 1)
	if info.AckFloor.Stream != seq || e.assertInboxRow(t, ctx, eventID, reservation.ID) != seq {
		t.Fatal("receipt and acknowledgement must refer to the recovered event")
	}
	e.assertDecision(t, ctx, e.tenant, reservation.ID, stock.OutcomeReleased, stock.ReasonCancelledBeforePayment, eventID, "payment:"+payment+":"+eventID.String())
	e.assertStock(t, ctx, e.tenant, "readiness", 1, 1)
}
