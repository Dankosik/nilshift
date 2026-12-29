//go:build integration

package rehearsal_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/examples/messaging/orders/internal/relayworker"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestSupersededRelayCannotRescheduleAcknowledgedPublication(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "..", "orders", "app,worker")
	server := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	check(err)
	defer func() { _ = db.Close(t.Context()) }()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(err)
	defer app.Close()
	pool, err := postgres.NewWorkerPool(ctx, "orders", c.Config("orders_worker"))
	check(err)
	defer pool.Close()
	pub, err := jetstream.Open(ctx, server.Config(broker.Publisher))
	check(err)
	defer pub.Conn.Close()
	denied := errors.New("access denied")
	setup := relayworker.Relay()
	setup.CheckAccess = func(context.Context, *pgxpool.Pool) error { return denied }
	if err := jobs.Run(ctx, pool, setup.Registry(pool, broker.Publish(pub))); !errors.Is(err, denied) {
		t.Fatalf("CheckAccess error = %v, want %v", err, denied)
	}
	check((rehearsal.Store{Pool: app}).CheckReplay(ctx))
	check(rehearsal.Save(ctx, app, uuid.New().String()))

	start := func(send bool) (chan struct{}, func()) {
		t.Helper()
		active, release := make(chan struct{}), make(chan struct{})
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		setup := relayworker.Relay()
		setup.MaxWorkers = 1
		go func() {
			defer close(done)
			done <- broker.RunRelay(run, pool, setup, nil, func(work context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
				var ack *js.PubAck
				var result error = js.ErrNoStreamResponse
				if send {
					ack, result = broker.Publish(pub)(work, stream, msg)
				}
				close(active)
				select {
				case <-work.Done():
					return nil, work.Err()
				case <-release:
					return ack, result
				}
			})
		}()
		select {
		case <-active:
		case err := <-done:
			stop()
			t.Fatalf("relay exited before publish: %v", err)
		case <-ctx.Done():
			stop()
			t.Fatal(ctx.Err())
		}
		return release, func() { stop(); check(<-done) }
	}
	first, stopFirst := start(false)
	defer stopFirst()
	_, err = db.Exec(ctx, "UPDATE app.river_job SET state='available' WHERE queue='publish' AND state='running'")
	check(err)
	second, stopSecond := start(true)
	defer stopSecond()
	close(first)
	stopFirst()
	var state string
	check(db.QueryRow(ctx, "SELECT state FROM app.river_job WHERE queue='publish' AND attempt=2").Scan(&state))
	if state != "running" {
		t.Fatalf("superseded failure changed replacement to %s", state)
	}
	close(second)
	pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond, `SELECT state='completed' AND attempt=2
		AND metadata->'publication'->>'sequence'='1' FROM app.river_job WHERE queue='publish'`)
}

func TestOrdersRelayPublicationBindingAccess(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "..", "orders", "app,worker")
	server := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	r := relayworker.Relay().Command("")
	cfg := relay.Config{Postgres: c.Config("orders_worker"), JetStream: server.Config(broker.Publisher)}
	exec := func(statement string) {
		t.Helper()
		if _, err := db.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	const (
		revoke = "REVOKE SELECT (event_id) ON app.draft_request FROM orders_worker"
		grant  = "GRANT SELECT (event_id) ON app.draft_request TO orders_worker"
	)
	exec(revoke)
	err = r.Run(ctx, cfg)
	if !errors.Is(err, jobs.ErrAccess) || err.Error() != jobs.ErrAccess.Error() {
		t.Fatalf("publication binding failure = %v, want redacted access error", err)
	}
	if _, cause := postgres.Classify(ctx, err); cause != pgerrcode.InsufficientPrivilege {
		t.Fatalf("publication binding failure cause = %q, want 42501", cause)
	}
	exec(grant)
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	if err := (rehearsal.Store{Pool: app}).CheckReplay(ctx); err != nil {
		t.Fatal(err)
	}
	prepared := make(chan func(context.Context) bool, 1)
	r.BeforeIntake = func(_ context.Context, ready func(context.Context) bool) error {
		prepared <- ready
		return nil
	}
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- r.Run(run, cfg) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	if err := rehearsal.Save(ctx, app, uuid.New().String()); err != nil {
		t.Fatal(err)
	}
	pgtest.AwaitSQL(t, db, 15*time.Second, 25*time.Millisecond,
		`SELECT EXISTS (SELECT FROM app.river_job WHERE queue='publish' AND state='completed'
			AND metadata->'publication'->>'stream'='ORDERS')`)
	var ready func(context.Context) bool
	select {
	case ready = <-prepared:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !ready(ctx) {
		t.Fatal("relay not ready after publishing the order")
	}
	exec(revoke)
	if ready(ctx) {
		t.Fatal("relay ready without binding access")
	}
	exec(grant)
	if !ready(ctx) {
		t.Fatal("relay did not recover binding access")
	}
}
