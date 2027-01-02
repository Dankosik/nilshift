//go:build integration

package jobs_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

type deliveryNotice struct {
	EventID string `json:"event_id"`
}

func (deliveryNotice) Kind() string                 { return "delivery_notice" }
func (deliveryNotice) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "courier"} }

type shipmentNotice struct {
	EventID string `json:"event_id"`
}

func (shipmentNotice) Kind() string                 { return "shipment_notice" }
func (shipmentNotice) KindAliases() []string        { return []string{"delivery_notice"} }
func (shipmentNotice) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "courier"} }

func TestWorkerCompatibility(t *testing.T) {
	t.Parallel()
	c := pgtest.Start(t)
	c.Prepare(t, "courier", "app,worker")
	opts := jobsmigrate.AppProducer("courier", migrate.Input{FS: fstest.MapFS{
		"00001_river.sql":   {Data: []byte(pgtest.ReadSQL(t, "internal/platform/jobs/jobsmigrate/schema.sql"))},
		"00002_enqueue.sql": {Data: []byte(pgtest.ReadSQL(t, "internal/platform/jobs/jobsmigrate/enqueue_app.sql"))},
		"00003_bonus.sql": {Data: []byte(`-- +goose Up
			CREATE TABLE app.notice(event_id text PRIMARY KEY, shipment int NOT NULL, status text NOT NULL);
			CREATE TABLE app.shipment(id int PRIMARY KEY, status text NOT NULL);
			CREATE TABLE app.ledger(shipment int NOT NULL, cents int NOT NULL);
			GRANT INSERT ON app.notice TO courier_app;
			GRANT SELECT ON app.notice, app.shipment, app.ledger TO courier_worker;
			GRANT UPDATE(status) ON app.shipment TO courier_worker;
			GRANT INSERT ON app.ledger TO courier_worker;
			INSERT INTO app.shipment VALUES (1,'delivered'),(2,'delivered'),(3,'in_transit'),(4,'in_transit');
			INSERT INTO app.ledger VALUES (1,500),(2,500);`)},
	}})
	opts.Config = c.Config("courier_migrator")
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
	db, err := pgx.Connect(t.Context(), c.AdminDSN("courier"))
	check(t, err)
	defer func() { _ = db.Close(t.Context()) }()
	startup, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	app, err := postgres.NewPool(startup, "courier", c.Config("courier_app"))
	check(t, err)
	defer app.Close()
	pool, err := postgres.NewWorkerPool(startup, "courier", c.Config("courier_worker"))
	check(t, err)
	defer pool.Close()
	client, err := enqueue.NewInserter()
	check(t, err)
	accept := func(event string, shipment int, status string, args jobs.RoutedArgs) int64 {
		t.Helper()
		ctx := t.Context()
		var id int64
		check(t, pgx.BeginFunc(ctx, app, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "INSERT INTO app.notice VALUES ($1,$2,$3)", event, shipment, status); err != nil {
				return err
			}
			job, err := client.InsertTx(ctx, tx, args, nil)
			if err == nil {
				id = job.Job.ID
			}
			return err
		}))
		return id
	}
	checkEffect := func(id int64, state string, attempt int, status string, cents ...int) {
		t.Helper()
		if state == "completed" {
			pgtest.AwaitSQL(t, db, 10*time.Second, 20*time.Millisecond,
				"SELECT state='completed' AND attempt=$2 FROM app.river_job WHERE id=$1", id, attempt)
		}
		var event, requested, actual, jobState string
		var attempts int
		var ledger []int
		check(t, db.QueryRow(t.Context(), `SELECT n.event_id,n.status,s.status,j.state,j.attempt,
			ARRAY(SELECT cents FROM app.ledger WHERE shipment=s.id ORDER BY cents DESC)
			FROM app.notice n JOIN app.river_job j ON j.args->>'event_id'=n.event_id
			JOIN app.shipment s ON s.id=n.shipment WHERE j.id=$1`, id).
			Scan(&event, &requested, &actual, &jobState, &attempts, &ledger))
		t.Logf("%s job=%d state=%s attempt=%d requested=%s shipment=%s ledger=%v",
			event, id, jobState, attempts, requested, actual, ledger)
		if jobState != state || attempts != attempt || actual != status || !slices.Equal(ledger, cents) {
			t.Fatalf("want state=%s attempt=%d shipment=%s ledger=%v", state, attempt, status, cents)
		}
	}
	withWorker := func(registry *jobs.Registry, exercise func()) {
		t.Helper()
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, registry) }()
		defer func() {
			stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}()
		exercise()
	}

	legacy := jobs.NewRegistry()
	jobs.RegisterLocal(legacy, 1, func(ctx context.Context, tx pgx.Tx, n deliveryNotice) error {
		var delivered bool
		err := tx.QueryRow(ctx, "SELECT status='delivered' FROM app.notice WHERE event_id=$1", n.EventID).Scan(&delivered)
		if err != nil || !delivered {
			return err
		}
		return postBonus(ctx, tx, shipmentNotice(n))
	}, func(ctx context.Context, tx pgx.Tx, n deliveryNotice) (bool, error) {
		return confirmBonus(ctx, tx, shipmentNotice(n))
	})
	missed := accept("missed", 1, "returned", deliveryNotice{"missed"})
	var separate int64
	withWorker(legacy, func() {
		checkEffect(missed, "completed", 1, "delivered", 500)
		separate = accept("separate", 2, "returned", shipmentNotice{"separate"})
		barrier := accept("control", 3, "delivered", deliveryNotice{"control"})
		checkEffect(barrier, "completed", 1, "delivered", 500)
		checkEffect(separate, "available", 0, "delivered", 500)
	})
	backlog := accept("backlog", 4, "delivered", deliveryNotice{"backlog"})
	blocked, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	if err := jobs.Run(blocked, pool, legacy); !errors.Is(err, jobs.ErrUnknownKind) {
		t.Fatalf("legacy restart with retained new kind: %v", err)
	}
	checkEffect(backlog, "available", 0, "in_transit")
	checkEffect(separate, "available", 0, "delivered", 500)
	current := jobs.NewRegistry()
	jobs.RegisterLocal(current, 1, postBonus, confirmBonus)
	withWorker(current, func() {
		checkEffect(backlog, "completed", 1, "delivered", 500)
		checkEffect(separate, "completed", 1, "returned", 500, -500)
		checkEffect(missed, "completed", 1, "delivered", 500)
		var unresolved []int64
		check(t, db.QueryRow(t.Context(), `SELECT ARRAY(
			SELECT j.id FROM app.notice n JOIN app.shipment s ON s.id=n.shipment
			JOIN app.river_job j ON j.args->>'event_id'=n.event_id
			WHERE n.status='returned' AND j.state='completed' AND j.queue='courier'
			AND (s.status<>'returned' OR (SELECT sum(cents) FROM app.ledger WHERE shipment=s.id)<>0)
		)`).Scan(&unresolved))
		if !slices.Equal(unresolved, []int64{missed}) {
			t.Fatalf("unresolved returns %v, want only job %d", unresolved, missed)
		}
		for _, attempt := range []int{2, 3} {
			check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
				_, err := client.JobRetryTx(t.Context(), tx, missed)
				return err
			}))
			checkEffect(missed, "completed", attempt, "returned", 500, -500)
		}
	})
}

func postBonus(ctx context.Context, tx pgx.Tx, n shipmentNotice) error {
	_, err := tx.Exec(ctx, `WITH changed AS (
		UPDATE app.shipment s SET status=n.status FROM app.notice n
		WHERE n.event_id=$1 AND s.id=n.shipment AND s.status<>n.status RETURNING s.id,s.status
	) INSERT INTO app.ledger SELECT id, CASE status WHEN 'delivered' THEN 500 WHEN 'returned' THEN -500 END FROM changed`, n.EventID)
	return err
}

func confirmBonus(ctx context.Context, tx pgx.Tx, n shipmentNotice) (bool, error) {
	var ok bool
	err := tx.QueryRow(ctx, `SELECT s.status=n.status AND EXISTS (
		SELECT FROM app.ledger WHERE shipment=s.id AND cents=CASE n.status WHEN 'delivered' THEN 500 WHEN 'returned' THEN -500 END)
		FROM app.notice n JOIN app.shipment s ON s.id=n.shipment WHERE n.event_id=$1`, n.EventID).Scan(&ok)
	return ok, err
}
