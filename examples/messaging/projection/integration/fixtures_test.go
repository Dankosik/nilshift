//go:build integration

package projection_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/examples/messaging/projection"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	logical = "snapshots.orders"
	entity  = "bb40eec4-828f-4f5b-bb8b-54dc53a0ccad"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

func connectAdmin(t *testing.T, c *pgtest.Cluster) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), c.AdminDSN("snapshots"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func message(t *testing.T, draft string, revision int64, quantity int32) event.Message {
	t.Helper()
	return messageWithProduct(t, draft, "81254c63-9f7d-46c1-8134-479092e76ebb", revision, quantity)
}

func messageWithProduct(t *testing.T, draft, product string, revision int64, quantity int32) event.Message {
	t.Helper()
	payload := &v1.OrderDrafted{
		DraftId: draft, ProductId: product, Quantity: new(quantity),
		Currency: "USD", AmountMinor: new(120 * int64(quantity)), OfferRevision: new(int64(8)),
	}
	id := uuid.NewV7()
	var (
		m   event.Message
		err error
	)
	if revision == 1 {
		m, err = drafted.Encode(id.String(), time.Now(), payload)
	} else {
		m, err = projection.Amended(id.String(), time.Now(), revision, payload)
	}
	check(t, err)
	return m
}

func db(t *testing.T) *pgtest.Cluster {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "snapshots", "worker")
	return cluster
}

func worker(t *testing.T, cfg postgres.Config) (*pgxpool.Pool, inbox.Handler) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "snapshots", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	handler, err := projection.Handler(logical)
	check(t, err)
	return pool, handler
}

func inspect(t *testing.T, c *pgtest.Cluster, sql string, args ...any) {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, c.AdminDSN("snapshots"))
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = conn.Close(cleanCtx)
	}()
	var ok bool
	check(t, conn.QueryRow(ctx, sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("unexpected durable state for %s", sql)
	}
}
