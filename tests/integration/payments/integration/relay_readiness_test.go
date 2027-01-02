//go:build integration

package integration_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/paymentrelay"
	payments "example.com/backend/internal/platform/payments/paymentschema"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/payments/events/outcome"
)

func TestPaymentsRelayReadiness(t *testing.T) {
	t.Parallel()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := payments.EventsMigrations()
	opts.Config = c.Config("payments_migrator")
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	pool := openWorkerPool(t, "payments", c.Config("payments_worker"))
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		check(t, err)
	}
	const (
		revoke = "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM payments_worker"
		grant  = "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO payments_worker"
	)
	r := paymentrelay.Runner(outcome.Publication())
	exec(revoke)
	if err := r.Command("").Run(ctx, relay.Config{Postgres: c.Config("payments_worker")}); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("periodic scheduling denied before broker configuration = %v, want access failure", err)
	}
	exec(grant)

	var calls atomic.Int32
	publish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		calls.Add(1)
		return nil, errors.New("no payment publications expected")
	}
	prepared := make(chan func(context.Context) bool, 1)
	var accessDeadline time.Time
	checkMode := r.CheckAccess
	r.CheckAccess = func(ctx context.Context, pool *pgxpool.Pool) error {
		if accessDeadline.IsZero() {
			accessDeadline, _ = ctx.Deadline()
		}
		return checkMode(ctx, pool)
	}
	before := func(startup context.Context, ready func(context.Context) bool) error {
		if deadline, ok := startup.Deadline(); !ok || !deadline.Equal(accessDeadline) {
			return errors.New("River startup did not share the mode check deadline")
		}
		prepared <- ready
		return nil
	}
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return broker.RunRelay(ctx, pool, r, before, publish)
	})
	awaitSQLOrDone(t, ctx, db, done, runErr, 15*time.Second, 25*time.Millisecond,
		`SELECT EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND attempt=0)`)
	var ready func(context.Context) bool
	select {
	case ready = <-prepared:
	case <-done:
		t.Fatal(runErr())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = backoff.Retry(ctx, func() (struct{}, error) {
		select {
		case <-done:
			return struct{}{}, backoff.Permanent(errors.New("relay stopped before readiness"))
		default:
		}
		if !ready(ctx) {
			return struct{}{}, errors.New("relay not ready with events mode and periodic scheduling")
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)))
	check(t, err)
	exec("UPDATE app.settlement_mode SET mode='local'")
	if ready(ctx) {
		t.Fatal("events relay ready in local mode")
	}
	exec("UPDATE app.settlement_mode SET mode='events'")
	if !ready(ctx) {
		t.Fatal("relay did not recover in events mode")
	}
	exec("REVOKE SELECT ON app.payment_facts FROM payments_worker")
	if ready(ctx) {
		t.Fatal("relay ready without access to the verified settlement fact")
	}
	exec("GRANT SELECT ON app.payment_facts TO payments_worker")
	if !ready(ctx) {
		t.Fatal("relay did not recover access to settlement facts")
	}
	exec(revoke)
	if ready(ctx) {
		t.Fatal("relay ready without periodic scheduling access")
	}
	exec(grant)
	if !ready(ctx) {
		t.Fatal("relay did not recover periodic scheduling access")
	}
	check(t, stop())
	if ready(ctx) || calls.Load() != 0 {
		t.Fatalf("stopped relay ready or publisher invoked %d times", calls.Load())
	}
}
