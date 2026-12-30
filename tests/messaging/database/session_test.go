//go:build integration

package database_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func testExternalAppPool(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "borrowed", "app,worker")
	c.Prepare(t, "otherdb", "app")
	admin := connect(t, c.AdminDSN("borrowed"))
	other := connect(t, c.AdminDSN("otherdb"))
	sql(t, other, `GRANT CONNECT ON DATABASE otherdb TO borrowed_app;
		GRANT USAGE ON SCHEMA app TO borrowed_app;
		ALTER ROLE borrowed_app IN DATABASE otherdb SET search_path = app, pg_temp`)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(c.DSN("borrowed_app"))
	check(t, err)
	cfg.MaxConns = 2
	cfg.ConnConfig.ConnectTimeout = time.Second
	var redirect atomic.Pointer[pgx.ConnConfig]
	cfg.BeforeConnect = func(_ context.Context, conn *pgx.ConnConfig) error {
		if target := redirect.Load(); target != nil {
			conn.Database, conn.User, conn.Password = target.Database, target.User, target.Password
		}
		return nil
	}
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		return postgres.CheckAppSession(ctx, conn, "borrowed")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer pool.Close()
	first, err := pool.Acquire(ctx)
	check(t, err)
	defer first.Release()

	if err := postgres.CheckAppSession(ctx, first.Conn(), "bad\x00owner"); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("invalid owner = %T, want ErrTarget", err)
	}
	tx, err := first.Begin(ctx)
	check(t, err)
	err = postgres.CheckAppSession(ctx, first.Conn(), "borrowed")
	check(t, tx.Rollback(ctx))
	if !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("active transaction = %T, want ErrTarget", err)
	}
	check(t, postgres.CheckAppSession(ctx, first.Conn(), "borrowed"))

	worker, err := pgx.ParseConfig(c.DSN("borrowed_worker"))
	check(t, err)
	otherDB := cfg.ConnConfig.Copy()
	otherDB.Database = "otherdb"
	for _, tc := range []struct {
		name            string
		target          *pgx.ConnConfig
		change, restore string
	}{
		{"role", worker, "", ""},
		{"database", otherDB, "", ""},
		{
			"search_path", nil,
			"ALTER ROLE borrowed_app IN DATABASE borrowed SET search_path = public, app",
			"ALTER ROLE borrowed_app IN DATABASE borrowed SET search_path = app, pg_temp",
		},
		{
			"read_only", nil,
			"ALTER ROLE borrowed_app SET default_transaction_read_only = on",
			"ALTER ROLE borrowed_app RESET default_transaction_read_only",
		},
		{"membership", nil, "GRANT pg_monitor TO borrowed_app", "REVOKE pg_monitor FROM borrowed_app"},
		{
			"migration_access", nil,
			"GRANT USAGE ON SCHEMA migrations TO borrowed_app",
			"REVOKE USAGE ON SCHEMA migrations FROM borrowed_app",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool.Reset()
			if tc.change != "" {
				sql(t, admin, tc.change)
			}
			redirect.Store(tc.target)
			err := pool.Ping(ctx)
			redirect.Store(nil)
			if tc.restore != "" {
				sql(t, admin, tc.restore)
			}
			if !errors.Is(err, postgres.ErrTarget) {
				t.Fatalf("misconfigured session = %T, want ErrTarget", err)
			}
			next, err := pool.Acquire(ctx)
			check(t, err)
			defer next.Release()
			if next.Conn().PgConn().PID() == first.Conn().PgConn().PID() {
				t.Fatal("repair reused the original session")
			}
			assertSQL(t, ctx, next.Conn(), "SELECT current_database() = 'borrowed' AND current_user = 'borrowed_app'")
		})
	}

	t.Run("schema_and_grants", func(t *testing.T) {
		check(t, pool.Ping(ctx))
		if err := command.CheckSchema(ctx, pool); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("missing receipts = %T, want ErrTarget", err)
		}
		sql(t, admin, platformSchema(t, "idempotency", "schema.sql"))
		check(t, command.CheckSchema(ctx, pool))
		check(t, command.CheckAccess(ctx, pool))
		sql(t, admin, "REVOKE INSERT ON app.request_receipt FROM borrowed_app")
		pool.Reset()
		check(t, pool.Ping(ctx))
		if err := command.CheckAccess(ctx, pool); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("missing receipt INSERT = %T, want ErrTarget", err)
		}
		sql(t, admin, "GRANT INSERT ON app.request_receipt TO borrowed_app")
		check(t, command.CheckAccess(ctx, pool))
	})
}
