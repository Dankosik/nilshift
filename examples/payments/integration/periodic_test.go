//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments/events/jobregistry"
	payrelay "example.com/backend/examples/payments/events/worker"
	"example.com/backend/examples/payments/internal/demo"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	outboxrelay "example.com/backend/internal/platform/outbox/relay"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payments "example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

type closePeriods struct{}

func (closePeriods) Kind() string { return "test_close_periods_v1" }

func TestPeriodicMaintenanceAcrossPaymentLeaders(t *testing.T) {
	ctx := t.Context()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := payments.EventsMigrations()
	opts.Config = c.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	pool := openWorkerPool(t, "payments", c.Config("payments_worker"))
	_, err = db.Exec(ctx, `CREATE TABLE app.period_close (period date PRIMARY KEY, job_id bigint NOT NULL);
		GRANT SELECT, INSERT ON app.period_close TO payments_worker`)
	check(t, err)

	schedule := func(r *jobs.Registry) {
		jobs.RegisterPeriodic[closePeriods](r, payenqueue.Queue, time.Second)
	}
	start := func(r *jobs.Registry, ready string) func() error {
		t.Helper()
		done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
			return jobs.Run(ctx, pool, r)
		})
		awaitSQLOrDone(t, ctx, db, done, runErr, 15*time.Second, 25*time.Millisecond, ready)
		return stop
	}

	inserter, err := enqueue.NewInserter()
	check(t, err)
	app := openPool(t, "payments", c.Config("payments_app"))
	check(t, pgx.BeginFunc(ctx, app, func(tx pgx.Tx) error {
		_, err := payenqueue.StartTx(ctx, tx, inserter, payenqueue.Spec{
			TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
			ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(),
			AmountMinor: 1200, Currency: "USD", PaymentToken: "tok_mode", PayBy: time.Now().Add(time.Hour),
		})
		return err
	}))
	publisher, err := jetstream.Open(ctx, broker.StartPayments(t).Config(broker.Publisher))
	check(t, err)
	t.Cleanup(publisher.Conn.Close)
	relay := jobregistry.Relay(&outboxrelay.Worker{Pool: pool, Policy: payrelay.Relay().Policy, Publish: publisher.Publish})
	worker, err := jobregistry.PaymentWorker(ctx, pool, 1, demo.Gateway{})
	check(t, err)
	stopPayment := start(worker, `SELECT EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='completed')
		AND EXISTS (SELECT FROM app.river_job WHERE kind='publish_event_v1')`)
	stopPublisher := start(relay, `SELECT EXISTS (SELECT FROM app.river_job j JOIN app.payment_facts f
		ON j.args->>'event_id'=f.event_id::text WHERE j.kind='publish_event_v1' AND j.state='completed'
		AND j.metadata->'publication'->>'stream'='PAYMENTS' AND (j.metadata->'publication'->>'sequence')::bigint > 0)`)
	check(t, stopPublisher())
	check(t, stopPayment())
	_, err = db.Exec(ctx, `UPDATE app.river_job SET finalized_at=now()-interval '30 days' WHERE state='completed';
		CREATE TEMP TABLE history AS SELECT id, kind, queue, args, metadata, state, finalized_at
		FROM app.river_job WHERE state='completed'`)
	check(t, err)

	jobs.RegisterMaintenance[closePeriods](relay)
	schedule(relay)
	_, err = db.Exec(ctx, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM payments_worker")
	check(t, err)
	startup, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := jobs.Run(startup, pool, relay); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("periodic leader without insert privileges: %v, want ErrAccess", err)
	}
	_, err = db.Exec(ctx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO payments_worker")
	check(t, err)
	stopRelay := start(relay, `SELECT EXISTS (SELECT FROM app.river_leader WHERE expires_at > now())
		AND EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND queue='payments' AND attempt=0)
		AND EXISTS (SELECT FROM app.river_job WHERE kind='test_close_periods_v1' AND queue='payments' AND attempt=0)`)
	var first int64
	check(t, db.QueryRow(ctx, `SELECT min(id) FROM app.river_job WHERE kind='test_close_periods_v1'`).Scan(&first))

	jobs.Register(worker, payenqueue.Queue, 1, river.WorkFunc(func(ctx context.Context, job *river.Job[closePeriods]) error {
		_, err := pool.Exec(ctx, `INSERT INTO app.period_close
			SELECT date '2025-01-04' - n, $1 FROM generate_series(1, 3) n ON CONFLICT DO NOTHING`, job.ID)
		return err
	}))
	schedule(worker)
	stopWorker := start(worker, `SELECT EXISTS (SELECT FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='test_close_periods_v1' AND j.state='completed' AND j.attempt=1 AND j.attempted_by[1] <> l.leader_id)`)
	check(t, stopRelay())
	pgtest.AwaitSQL(t, db, 20*time.Second, 25*time.Millisecond, `SELECT count(*) >= 2
		AND EXISTS (SELECT FROM app.river_job j CROSS JOIN app.river_leader l
			WHERE j.kind='payment_reconcile_v1' AND j.state='completed' AND j.created_at >= l.elected_at
				AND j.attempted_by[1]=l.leader_id)
		FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='test_close_periods_v1' AND j.state='completed' AND j.created_at >= l.elected_at
			AND j.attempted_by[1]=l.leader_id`)
	check(t, stopWorker())
	stopRestart := start(worker, `SELECT EXISTS (SELECT FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='test_close_periods_v1' AND j.state='completed' AND j.created_at >= l.elected_at
			AND j.attempted_by[1]=l.leader_id)`)
	check(t, stopRestart())
	var retained bool
	check(t, db.QueryRow(ctx, `SELECT NOT EXISTS (
		SELECT id, kind, queue, args, metadata, state, finalized_at FROM history
		EXCEPT SELECT id, kind, queue, args, metadata, state, finalized_at FROM app.river_job
	) AND EXISTS (SELECT FROM app.river_job j JOIN app.payment_facts f ON j.args->>'event_id'=f.event_id::text
		WHERE j.kind='publish_event_v1' AND j.state='completed')`).Scan(&retained))
	if !retained {
		t.Fatal("payment history or confirmed publication changed across maintenance leaders")
	}
	var closed int
	check(t, db.QueryRow(ctx, `SELECT count(*) FROM app.period_close WHERE job_id=$1`, first).Scan(&closed))
	if closed != 3 {
		t.Fatalf("first scan still owns %d closed periods, want 3", closed)
	}
}
