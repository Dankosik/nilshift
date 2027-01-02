//go:build integration

package webhook_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web/pgapi"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/tests/fixtures/pgtest"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type database struct {
	cluster     *pgtest.Cluster
	admin       *pgx.Conn
	app, worker *pgxpool.Pool
}

func setup(t *testing.T) database {
	t.Helper()
	c := pgtest.Start(t)
	c.Prepare(t, "hooks", "app,worker")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	migrator, err := pgxpool.New(ctx, c.DSN("hooks_migrator"))
	check(t, err)
	defer migrator.Close()
	check(t, jobsmigrate.Apply(ctx, migrator))
	for _, file := range []string{"jobs/migrate/schema.sql", "jobs/migrate/enqueue_app.sql", "webhook/ingest/schema.sql"} {
		script, err := os.ReadFile("../../../internal/platform/" + file)
		check(t, err)
		_, err = migrator.Exec(ctx, string(script))
		check(t, err)
	}
	check(t, postgres.CheckAccess(ctx, migrator, schema.VerifySQL))
	admin, err := pgx.Connect(ctx, c.AdminDSN("hooks"))
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = admin.Close(ctx)
	})
	app, err := postgres.NewPool(ctx, "hooks", c.Config("hooks_app"))
	check(t, err)
	t.Cleanup(app.Close)
	worker, err := postgres.NewWorkerPool(ctx, "hooks", c.Config("hooks_worker"))
	check(t, err)
	t.Cleanup(worker.Close)
	return database{cluster: c, admin: admin, app: app, worker: worker}
}

func TestWebhook(t *testing.T) {
	db := setup(t)
	t.Run("separate_permissions", func(t *testing.T) {
		check(t, schema.CheckAccess(t.Context(), db.app))
		db.exec(t, "ALTER TABLE app.webhook_conflicts RENAME TO missing_conflicts")
		t.Cleanup(func() { db.cleanupExec(t, "ALTER TABLE IF EXISTS app.missing_conflicts RENAME TO webhook_conflicts") })
		err := schema.CheckAccess(t.Context(), db.app)
		db.exec(t, "ALTER TABLE app.missing_conflicts RENAME TO webhook_conflicts")
		if phase, cause := pgapi.Failure(err); !errors.Is(err, enqueue.ErrAccess) || phase != "startup" || cause != "postgres_target" {
			t.Errorf("missing conflicts table: %v, %s %s", err, phase, cause)
		}
		check(t, postgres.CheckAccess(t.Context(), db.app, "SELECT "+schema.AccessSQL))
		check(t, postgres.CheckAccess(t.Context(), db.worker, "SELECT "+schema.WorkerAccessSQL))
		check(t, postgres.CheckAccess(t.Context(), db.app, `SELECT has_table_privilege('app.webhook_events','SELECT')
        AND NOT has_column_privilege('app.webhook_events','outcome','UPDATE')
        AND NOT has_column_privilege('app.webhook_conflicts','resolution','UPDATE')`))
		check(t, postgres.CheckAccess(t.Context(), db.worker, `SELECT has_column_privilege('app.webhook_events','outcome','UPDATE')
        AND NOT has_column_privilege('app.webhook_events','projection','UPDATE')
        AND NOT has_any_column_privilege('app.webhook_events','INSERT')`))
	})
	t.Run("http_matrix", db.matrix)
	t.Run("native_pool", func(t *testing.T) {
		db.reset(t)
		pool, err := pgxpool.New(t.Context(), db.cluster.DSN("hooks_app")+"&connect_timeout=0")
		check(t, err)
		t.Cleanup(pool.Close)
		s := mounted(t, pool, "acct_a")
		expect(t, s, request(t.Context(), s, body), 200, "")
		db.assert(t, one)
	})
	t.Run("missing_event_time", db.missingEventTime)
	t.Run("write_budget", db.writeBudget)
	t.Run("mandatory_writes", db.failure)
	t.Run("concurrent", db.concurrent)
	t.Run("unknown_commit", db.unknown)
	t.Run("attempts", db.attempts)
	t.Run("attempt_decisions", db.attemptDecisions)
	t.Run("redrive", db.redrive)
}
