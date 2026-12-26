//go:build integration

package jobs_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestRiverCleanerSignals(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, ordersRoot, "orders", "app,worker")
	db := adminConn(t, c)
	pool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
	_, err := db.Exec(t.Context(), `INSERT INTO app.river_job(kind, queue, args, max_attempts, state, finalized_at)
		VALUES ('jobs_startup_test_v1', 'startup_test', '{"token":"private_job_canary"}', 1, 'completed', now()-interval '2 days')`)
	check(t, err)

	run := func(r *jobs.Registry, marker string) string {
		t.Helper()
		out := newLineWatcher()
		prev := slog.Default()
		slog.SetDefault(service.NewLogger(out))
		defer slog.SetDefault(prev)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		var started time.Time
		check(t, db.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started))
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, r) }()
		defer func() {
			cancel()
			check(t, <-done)
		}()
		var id string
		pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond, `SELECT EXISTS(SELECT FROM app.river_leader WHERE expires_at > now())
			AND EXISTS (SELECT FROM app.river_queue WHERE updated_at >= $1)`, started)
		check(t, db.QueryRow(ctx, "SELECT leader_id FROM app.river_leader").Scan(&id))
		logs, err := backoff.Retry(ctx, func() (string, error) {
			logs := out.String()
			if strings.Contains(logs, marker) {
				return logs, nil
			}
			return "", errors.New("missing River cleaner signal")
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)))
		check(t, err)
		if strings.Contains(logs, "private_job_canary") || strings.Contains(logs, "lock timeout") || strings.Contains(logs, "SQLSTATE") {
			t.Fatal("raw River diagnostics")
		}
		for line := range strings.Lines(logs) {
			if !strings.Contains(line, `"msg":"river retention"`) && !strings.Contains(line, marker) {
				continue
			}
			if !strings.Contains(line, `"client_id":"`+id+`"`) || !strings.Contains(line, `"database":"orders"`) ||
				!strings.Contains(line, `"schema":"app"`) {
				t.Fatal("River signal missing client identity")
			}
		}
		return logs
	}
	held := run(newStartupRegistry(), `"completed_retention_ns":-1`)
	if strings.Contains(held, "last_success_at") || !strings.Contains(held, `"mode":"hold"`) {
		t.Fatal("holding jobs reported a successful run or the wrong mode")
	}
	reg := newStartupRegistry()
	reg.EnableSchemaWideCompletedCleanup(24*time.Hour, startupJobArgs{}.Kind())
	lock := adminConn(t, c)
	check(t, pgx.BeginFunc(t.Context(), lock, func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "SELECT id FROM app.river_job FOR UPDATE")
		check(t, err)
		failed := run(reg, `"reason":"job_cleaner_failed"`)
		if !strings.Contains(failed, `"outcome":"unknown"`) || strings.Contains(failed, "deleted_count") || strings.Contains(failed, "last_success_at") {
			t.Fatal("failed run claimed a result")
		}
		return nil
	}))
	ok := run(reg, `"last_success_at"`)
	if !strings.Contains(ok, `"completed_retention_ns":86400000000000`) || !strings.Contains(ok, `"mode":"cleanup"`) ||
		!strings.Contains(ok, `"outcome":"ok"`) || !strings.Contains(ok, `"deleted_count":1`) {
		t.Fatal("missing successful cleanup diagnostics")
	}
	var count int
	check(t, db.QueryRow(t.Context(), "SELECT count(*) FROM app.river_job").Scan(&count))
	if count != 0 {
		t.Fatal("cleanup not committed")
	}
}
