//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/audit"
	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestRedelivery(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "audit", "worker")
	b := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := runner.Config{Postgres: cluster.Config("audit_worker"), JetStream: b.Config(broker.Subscriber), Generation: "g1", LogicalConsumer: "audit.order_drafted", Durable: "AUDIT_ORDER_DRAFTED"}
	pool, err := postgres.NewWorkerPool(ctx, "audit", cfg.Postgres)
	check(err)
	defer pool.Close()
	open := func(role string) *jetstream.Client {
		c, err := jetstream.Open(ctx, b.Config(role))
		check(err)
		t.Cleanup(c.Conn.Close)
		return c
	}
	observer, err := open(broker.Provisioner).JS.Consumer(ctx, "ORDERS", cfg.Durable)
	check(err)
	id := uuid.NewV7().String()
	draft := uuid.New().String()
	msg, err := drafted.Contract.Encode(id, event.Occurrence{Entity: draft, Revision: 1, OccurredAt: time.Now()}, &v1.OrderDrafted{DraftId: draft, ProductId: uuid.New().String(), Quantity: new(int32(3)), AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(7))})
	check(err)
	ack, err := broker.Send(ctx, open(broker.Publisher), "ORDERS", msg)
	check(err)
	consumer, err := open(broker.Subscriber).JS.Consumer(ctx, "ORDERS", cfg.Durable)
	check(err)
	it, err := consumer.Messages(js.PullMaxMessagesWithBytesLimit(1, jetstream.PullBytes(consumer.CachedInfo().Config)), js.PullExpiry(jetstream.PullExpiry))
	check(err)
	defer it.Stop()
	first, err := it.Next(js.NextContext(ctx))
	check(err)
	md, err := first.Metadata()
	check(err)
	if md.NumDelivered != 1 || md.Sequence.Stream != ack.Sequence {
		t.Fatal("unexpected first delivery")
	}
	d := inbox.Delivery{Message: event.Message{Subject: first.Subject(), Data: first.Data()}, Stream: md.Stream, Sequence: md.Sequence.Stream, Generation: cfg.Generation, LogicalConsumer: cfg.LogicalConsumer}
	handler, err := audit.Subscriber().Apply(cfg.LogicalConsumer)
	check(err)
	check(inbox.Process(ctx, pool, d, handler))
	it.Stop()
	state := func() {
		t.Helper()
		var ok bool
		check(pool.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(event_id=$1 AND draft_id=$2 AND amount_minor=500)
 AND (SELECT count(*)=1 FROM app.inbox) AND NOT EXISTS(TABLE app.inbox_quarantine) FROM app.audit_entry`, id, draft).Scan(&ok))
		if !ok {
			t.Fatal("expected one matching audit entry, one receipt and no quarantine")
		}
	}
	state()
	info, err := observer.Info(ctx)
	check(err)
	if info.NumAckPending != 1 || info.AckFloor.Stream >= ack.Sequence {
		t.Fatal("missing unacknowledged delivery")
	}
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- audit.Subscriber().Run(run, cfg) }()
	defer func() { stop(); check(<-done) }()
	wait, finish := context.WithTimeout(ctx, 10*time.Second)
	defer finish()
	_, err = backoff.Retry(wait, func() (bool, error) {
		info, err := observer.Info(wait)
		if err != nil {
			return false, backoff.Permanent(err)
		}
		if info.Delivered.Consumer != 2 || info.AckFloor.Stream != ack.Sequence || info.NumAckPending != 0 {
			return false, errors.New("waiting for second delivery and ACK")
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)))
	check(err)
	state()
	t.Logf("Event %s acknowledged on delivery 2 with one audit entry", id)
}
