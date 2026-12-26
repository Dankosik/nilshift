//go:build integration

package handler_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/outbox/record"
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
	var pub outbox.PublishEventV1
	check(t, admin.QueryRow(ctx, `SELECT j.id, j.args FROM app.river_job j
		JOIN app.draft_request d ON d.publication_job_id=j.id
		WHERE j.queue='publish' AND j.kind='publish_event_v1'`).Scan(&original, &pub))
	check(t, admin.QueryRow(ctx, `INSERT INTO app.river_job (args, kind, max_attempts, queue)
		SELECT args, kind, max_attempts, queue FROM app.river_job WHERE id=$1 RETURNING id`, original).Scan(&replacement))
	if err := obligation.Check(ctx, worker, replacement, pub); !errors.Is(err, obligation.ErrInvalid) {
		t.Fatalf("replacement job with identical bytes = %v, want invalid binding", err)
	}
	check(t, obligation.Check(ctx, worker, original, pub))
	_, err = admin.Exec(ctx, `UPDATE app.draft_request SET publication_binding=decode(repeat('00',32),'hex')
		WHERE publication_job_id=$1`, original)
	check(t, err)
	if err := obligation.Check(ctx, worker, original, pub); !errors.Is(err, obligation.ErrInvalid) {
		t.Fatalf("original job with mismatched binding = %v, want invalid binding", err)
	}
}
