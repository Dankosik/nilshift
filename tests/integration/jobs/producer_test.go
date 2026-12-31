//go:build integration

package jobs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestProducerWriteReadiness(t *testing.T) {
	t.Parallel()
	cluster := pgtest.Start(t)
	cfg := cluster.Provision(t, ordersRoot).App
	cfg.MaxConns = 1
	admin := adminConn(t, cluster)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "orders", cfg)
	check(t, err)
	defer pool.Close()

	plain := func(_ context.Context, life *proc.Scope) (*river.Client[pgx.Tx], error) {
		return producer.Attach(life, pool)
	}
	drafts := func(_ context.Context, life *proc.Scope) (*river.Client[pgx.Tx], error) {
		db := postgres.Observer{Pool: pool, Message: "draft producer"}
		return producer.AttachWithAccess(life, db, "draft", "has_table_privilege('app.draft_request','INSERT')")
	}
	client, jobs, err := proc.Open(ctx, time.Second, plain)
	check(t, err)
	defer jobs.Close(ctx)
	_, orders, err := proc.Open(ctx, time.Second, drafts)
	check(t, err)
	defer orders.Close(ctx)

	var key idempotency.Scope
	check(t, admin.QueryRow(ctx, `INSERT INTO app.request_receipt
		(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
		VALUES (gen_random_uuid(), gen_random_uuid(), 'cancel_draft', gen_random_uuid(), 1, '{}', 1, 200, '"cancelled"')
		RETURNING tenant_id, principal_id, operation, idempotency_key`).
		Scan(&key.TenantID, &key.PrincipalID, &key.Operation, &key.Key))
	insert := func() error {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			_, err := client.InsertTx(ctx, tx, startupJobArgs{Token: "accepted"}, nil)
			return err
		})
	}
	denied := func(build func(context.Context, *proc.Scope) (*river.Client[pgx.Tx], error), live *proc.Resources) {
		t.Helper()
		if err := live.CheckAccess(ctx); !errors.Is(err, postgres.ErrTarget) {
			t.Errorf("producer readiness: got %v, want target refusal", err)
		}
		if client, life, err := proc.Open(ctx, time.Second, build); !errors.Is(err, postgres.ErrTarget) || client != nil || life != nil {
			t.Errorf("producer startup: got %v, want target refusal without a client", err)
		}
	}

	_, err = pool.Exec(ctx, "SET default_transaction_read_only = on")
	check(t, err)
	err = insert()
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.ReadOnlySQLTransaction {
		t.Fatalf("read-only insert: got %v, want SQLSTATE 25006", err)
	}
	denied(plain, jobs)
	denied(drafts, orders)
	check(t, idempotency.CheckLookupAccess(ctx, pool))
	saved, err := idempotency.Lookup(ctx, pool, key)
	check(t, err)
	if string(saved.Response) != `"cancelled"` {
		t.Fatalf("read-only recovery: got %s", saved.Response)
	}
	_, err = pool.Exec(ctx, "RESET default_transaction_read_only")
	check(t, err)
	check(t, jobs.CheckAccess(ctx))
	check(t, orders.CheckAccess(ctx))
	var called bool
	check(t, admin.QueryRow(ctx, "SELECT is_called FROM app.river_job_id_seq").Scan(&called))
	if called {
		t.Fatal("startup or readiness allocated a job ID")
	}
	check(t, insert())

	_, err = admin.Exec(ctx, "REVOKE INSERT (args) ON app.river_job FROM orders_app")
	check(t, err)
	if err := insert(); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("insert without args privilege: got %v, want SQLSTATE 42501", err)
	}
	denied(plain, jobs)
	denied(drafts, orders)
	_, err = admin.Exec(ctx, "GRANT INSERT (args) ON app.river_job TO orders_app")
	check(t, err)
	check(t, jobs.CheckAccess(ctx))
	check(t, orders.CheckAccess(ctx))

	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.draft_request FROM orders_app")
	check(t, err)
	check(t, jobs.CheckAccess(ctx))
	denied(drafts, orders)
	_, err = admin.Exec(ctx, "GRANT INSERT ON app.draft_request TO orders_app")
	check(t, err)
	check(t, orders.CheckAccess(ctx))

	var tokens []string
	check(t, admin.QueryRow(ctx, "SELECT array_agg(args->>'token') FROM app.river_job").Scan(&tokens))
	if len(tokens) != 1 || tokens[0] != "accepted" {
		t.Fatalf("committed jobs after restoring writes: %v", tokens)
	}
}
