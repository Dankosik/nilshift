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
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/messaging/orders/integration"
	"example.com/backend/tests/messaging/orders/internal/relayworker"
)

func TestOrdersRelay(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "..", "orders", "app,worker")
	server := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	check := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	check(t, err)
	defer func() { _ = db.Close(context.WithoutCancel(ctx)) }()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	defer app.Close()
	pool, err := postgres.NewWorkerPool(ctx, "orders", c.Config("orders_worker"))
	check(t, err)
	defer pool.Close()
	pub, err := jetstream.Open(ctx, server.Config(broker.Publisher))
	check(t, err)
	defer pub.Conn.Close()
	exec := func(t *testing.T, statement string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		check(t, err)
	}

	t.Run("superseded_cannot_reschedule_acknowledged_publication", func(t *testing.T) {
		check(t, (rehearsal.Store{Pool: app}).CheckReplay(ctx))
		check(t, rehearsal.Save(ctx, app, uuid.New().String()))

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
						ack, result = pub.Publish(work, stream, msg)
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
			return release, func() { stop(); check(t, <-done) }
		}
		first, stopFirst := start(false)
		defer stopFirst()
		exec(t, "UPDATE app.river_job SET state='available' WHERE queue='publish' AND state='running'")
		second, stopSecond := start(true)
		defer stopSecond()
		close(first)
		stopFirst()
		var state string
		check(t, db.QueryRow(ctx, "SELECT state FROM app.river_job WHERE queue='publish' AND attempt=2").Scan(&state))
		if state != "running" {
			t.Fatalf("superseded failure changed replacement to %s", state)
		}
		close(second)
		pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond, `SELECT state='completed' AND attempt=2
			AND metadata->'publication'->>'sequence'='1' FROM app.river_job WHERE queue='publish'`)
	})

	t.Run("publication_binding_verify", func(t *testing.T) {
		exec(t, "TRUNCATE app.order_draft, app.draft_request, app.river_job RESTART IDENTITY CASCADE")
		check(t, rehearsal.Save(ctx, app, uuid.New().String()))
		var original, replacement int64
		var args outbox.PublishEvent
		check(t, db.QueryRow(ctx, `SELECT j.id, j.args FROM app.river_job j
			JOIN app.draft_request d ON d.publication_job_id=j.id
			WHERE j.queue='publish' AND j.kind='publish_event'`).Scan(&original, &args))
		check(t, db.QueryRow(ctx, `INSERT INTO app.river_job (args, kind, max_attempts, queue)
			SELECT args, kind, max_attempts, queue FROM app.river_job WHERE id=$1 RETURNING id`, original).Scan(&replacement))
		r := relayworker.Relay()
		check(t, r.CheckAccess(ctx, pool))
		sends := 0
		w := relay.Worker{Pool: pool, Verify: r.Verify, Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			sends++
			return nil, context.DeadlineExceeded
		}}
		verify := func(jobID int64, candidate outbox.PublishEvent, want error, terminal bool) {
			t.Helper()
			sends = 0
			job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: jobID, Queue: outbox.Queue}, Args: candidate}
			err := w.Work(ctx, job)
			_, stopped := errors.AsType[*river.JobCancelError](err)
			wantSends := 0
			if errors.Is(want, relay.ErrUnconfirmed) {
				wantSends = 1
			}
			if !errors.Is(err, want) || stopped != terminal || sends != wantSends {
				t.Fatalf("relay got %v after %d sends, want %v and terminal=%v", err, sends, want, terminal)
			}
		}
		verify(replacement, args, relay.ErrMismatch, true)
		altered := args
		altered.Stream = "OTHER"
		verify(original, altered, relay.ErrMismatch, true)
		altered = args
		altered.Data = []byte("invalid!")
		verify(original, altered, relay.ErrMismatch, true)
		exec(t, "REVOKE SELECT (publication_binding) ON app.draft_request FROM orders_worker")
		t.Cleanup(func() {
			_, _ = db.Exec(context.WithoutCancel(ctx), "GRANT SELECT (publication_binding) ON app.draft_request TO orders_worker")
		})
		verify(original, args, relay.ErrRead, false)
		exec(t, "GRANT SELECT (publication_binding) ON app.draft_request TO orders_worker")
		verify(original, args, relay.ErrUnconfirmed, false)
		_, err = db.Exec(ctx, `UPDATE app.draft_request SET publication_binding=decode(repeat('00',32),'hex') WHERE publication_job_id=$1`, original)
		check(t, err)
		verify(original, args, relay.ErrMismatch, true)
		_, err = db.Exec(ctx, "DELETE FROM app.draft_request WHERE publication_job_id=$1", original)
		check(t, err)
		verify(original, args, relay.ErrMissing, true)
	})

	t.Run("publication_binding_access", func(t *testing.T) {
		exec(t, "TRUNCATE app.order_draft, app.draft_request, app.river_job RESTART IDENTITY CASCADE")
		r := relayworker.Relay().Command("")
		cfg := relay.Config{Postgres: c.Config("orders_worker"), JetStream: server.Config(broker.Publisher)}
		const (
			revoke = "REVOKE SELECT (event_id) ON app.draft_request FROM orders_worker"
			grant  = "GRANT SELECT (event_id) ON app.draft_request TO orders_worker"
		)
		exec(t, revoke)
		t.Cleanup(func() { _, _ = db.Exec(context.WithoutCancel(ctx), grant) })
		err := r.Run(ctx, cfg)
		if !errors.Is(err, jobs.ErrAccess) || err.Error() != jobs.ErrAccess.Error() {
			t.Fatalf("publication binding failure = %v, want redacted access error", err)
		}
		if _, cause := postgres.Classify(ctx, err); cause != pgerrcode.InsufficientPrivilege {
			t.Fatalf("publication binding failure cause = %q, want 42501", cause)
		}
		exec(t, grant)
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
		check(t, rehearsal.Save(ctx, app, uuid.New().String()))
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
		exec(t, revoke)
		if ready(ctx) {
			t.Fatal("relay ready without binding access")
		}
		exec(t, grant)
		if !ready(ctx) {
			t.Fatal("relay did not recover binding access")
		}
	})
}
