//go:build integration

package handler_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/examples/messaging/orders/internal/relayworker"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestOrdersRestorePublicationBinding(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	app, err := postgres.NewPool(ctx, "orders", cluster.Config("orders_app"))
	check(t, err)
	t.Cleanup(app.Close)
	check(t, app.Ping(ctx))
	check(t, rehearsal.Save(ctx, app, uuid.New().String()))
	worker, err := postgres.NewWorkerPool(ctx, "orders", cluster.Config("orders_worker"))
	check(t, err)
	t.Cleanup(worker.Close)
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("orders"))
	check(t, err)
	defer func() {
		clean, cancel := cleanupContext(t)
		defer cancel()
		_ = admin.Close(clean)
	}()

	var original, replacement int64
	var pub outbox.PublishEvent
	check(t, admin.QueryRow(ctx, `SELECT j.id, j.args FROM app.river_job j
		JOIN app.draft_request d ON d.publication_job_id=j.id
		WHERE j.queue='publish' AND j.kind='publish_event'`).Scan(&original, &pub))
	check(t, admin.QueryRow(ctx, `INSERT INTO app.river_job (args, kind, max_attempts, queue)
		SELECT args, kind, max_attempts, queue FROM app.river_job WHERE id=$1 RETURNING id`, original).Scan(&replacement))
	r := relayworker.Relay(jobregistry.Relay)
	check(t, r.CheckAccess(ctx, worker))
	sends := 0
	w := relay.Worker{Pool: worker, Verify: r.Verify, Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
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
	verify(replacement, pub, relay.ErrMismatch, true)
	altered := pub
	altered.Stream = "OTHER"
	verify(original, altered, relay.ErrMismatch, true)
	altered = pub
	altered.Data = []byte("invalid!")
	verify(original, altered, relay.ErrMismatch, true)
	_, err = admin.Exec(ctx, "REVOKE SELECT (publication_binding) ON app.draft_request FROM orders_worker")
	check(t, err)
	verify(original, pub, relay.ErrRead, false)
	_, err = admin.Exec(ctx, "GRANT SELECT (publication_binding) ON app.draft_request TO orders_worker")
	check(t, err)
	verify(original, pub, relay.ErrUnconfirmed, false)
	_, err = admin.Exec(ctx, `UPDATE app.draft_request SET publication_binding=decode(repeat('00',32),'hex')
		WHERE publication_job_id=$1`, original)
	check(t, err)
	verify(original, pub, relay.ErrMismatch, true)
	_, err = admin.Exec(ctx, "DELETE FROM app.draft_request WHERE publication_job_id=$1", original)
	check(t, err)
	verify(original, pub, relay.ErrMissing, true)
}
