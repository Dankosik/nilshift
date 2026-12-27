//go:build integration

package expiryworker_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.yaml.in/yaml/v4"

	"example.com/backend/examples/messaging/orders/maintenance"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

func cutoffTime() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond).Add(-24 * time.Hour)
}

func prune(t *testing.T, pool *pgxpool.Pool, cutoff time.Time, batch, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if n, err := maintenance.PruneDraftChecks(ctx, pool, cutoff, batch); err != nil || n != want {
		t.Fatalf("want %d confirmed deletions, got %d, %v", want, n, err)
	}
}

func (l *lab) pruneChecks(t *testing.T) {
	pool := l.operator
	cutoff := cutoffTime()
	l.exec(t, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, finalized_at)
		SELECT 'order_draft_expiry_v1','default','{}',1,s::app.river_job_state,
			CASE WHEN s IN ('completed','cancelled','discarded') THEN $1::timestamptz - age END
		FROM (VALUES ('completed', interval '2 hours'), ('completed', interval '1 microsecond'), ('completed', interval '0'),
			('completed', interval '-1 second'), ('cancelled', interval '2 hours'), ('discarded', interval '2 hours'),
			('scheduled',null),('available',null),('running',null),('retryable',null),('pending',null)) j(s,age)`, cutoff)
	l.exec(t, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, finalized_at) VALUES
		('order_draft_expiry_v1','other','{}',1,'completed',$1),
		('other','default','{}',1,'completed',$1),
		('publish_event','publish','{}',1,'completed',$1)`, cutoff.Add(-time.Hour))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	worker := workerPool(t, l.c.Config("orders_worker"))
	if n, err := maintenance.PruneDraftChecks(ctx, worker, cutoff, 1); !errors.Is(err, jobs.ErrAccess) || n != 0 {
		t.Fatalf("worker could prune jobs: %d, %v", n, err)
	}
	result, err := maintenance.PreviewDraftChecks(ctx, pool, cutoff)
	check(t, err)
	if result.EligibleCount != 2 || result.NonCompletedCount != 7 || result.NotDueCount != 2 || result.OldestEligibleSeconds == nil || *result.OldestEligibleSeconds != 7200 {
		t.Fatalf("preview = %+v", result)
	}
	l.assert(t, "SELECT count(*)=14 FROM app.river_job")
	cfg := filepath.Join(t.TempDir(), "prune.yaml")
	raw, err := yaml.Marshal(map[string]any{
		"Postgres":                   l.c.Config("orders_cleanup"),
		"ApprovedFinalizationCutoff": cutoff.Format(time.RFC3339Nano),
		"TimeoutMillis":              5000,
		"BatchSize":                  1,
	})
	check(t, err)
	check(t, os.WriteFile(cfg, raw, 0o600))
	cmd := jobs.PruneCommand{Owner: "orders", Scope: maintenance.DraftChecks()}
	for _, args := range [][]string{{"-f", cfg}, {"delete", "-f", cfg}, {"execute", "-f", cfg, "all"}} {
		if err := cmd.Run(t.Context(), args); !errors.Is(err, jobs.ErrPruneConfig) {
			t.Fatalf("unsafe invocation returned %v", err)
		}
	}
	var logs bytes.Buffer
	prevLog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(prevLog)

	check(t, cmd.Run(t.Context(), []string{"preview", "-f", cfg}))
	previewLog := logs.String()
	if !strings.Contains(previewLog, "eligible_count=2") ||
		!strings.Contains(previewLog, "oldest_eligible_seconds=7200") ||
		strings.Contains(previewLog, "oldest_eligible_seconds=0x") {
		t.Fatalf("unexpected preview log: %q", previewLog)
	}
	l.assert(t, "SELECT count(*)=14 FROM app.river_job")
	logs.Reset()
	check(t, cmd.Run(t.Context(), []string{"execute", "-f", cfg}))
	executeLog := logs.String()
	if !strings.Contains(executeLog, "deleted_count=1") || !strings.Contains(executeLog, "last_success_at=") {
		t.Fatalf("unexpected execute log: %q", executeLog)
	}
	l.assert(t, "SELECT count(*)=13 FROM app.river_job")
	prune(t, pool, cutoff, 1, 1)
	prune(t, pool, cutoff, 1, 0)
	l.assert(t, `SELECT count(*)=12 AND count(*) FILTER (WHERE kind='order_draft_expiry_v1' AND queue='default'
		AND state='completed' AND finalized_at < $1)=0 FROM app.river_job`, cutoff)
	logs.Reset()
	check(t, cmd.Run(t.Context(), []string{"preview", "-f", cfg}))
	emptyLog := logs.String()
	if !strings.Contains(emptyLog, "eligible_count=0") || strings.Contains(emptyLog, "oldest_eligible_seconds=") {
		t.Fatalf("unexpected empty preview log: %q", emptyLog)
	}
	result, err = maintenance.PreviewDraftChecks(ctx, pool, cutoff)
	check(t, err)
	if result.EligibleCount != 0 || result.OldestEligibleSeconds != nil {
		t.Fatalf("empty preview = %+v", result)
	}
}

func (l *lab) completedChecks(t *testing.T, n int) {
	t.Helper()
	l.exec(t, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, finalized_at)
		SELECT 'order_draft_expiry_v1','default',$1,10,'completed',now()-interval '2 days' FROM generate_series(1,$2::integer)`, l.args, n)
}

func (l *lab) pruneWithRetry(t *testing.T) {
	l.completedChecks(t, 3)
	pool := l.operator
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := l.db.Begin(ctx)
	check(t, err)
	defer rollback(t, tx)
	var held, retry int64
	check(t, tx.QueryRow(ctx, "SELECT id FROM app.river_job ORDER BY id LIMIT 1 FOR UPDATE").Scan(&held))
	check(t, tx.QueryRow(ctx, "SELECT max(id) FROM app.river_job").Scan(&retry))
	_, err = l.client.JobRetryTx(ctx, tx, retry)
	check(t, err)
	cutoff := cutoffTime()
	preview, err := maintenance.PreviewDraftChecks(ctx, pool, cutoff)
	check(t, err)
	if preview.EligibleCount != 3 {
		t.Fatal("preview hid locked candidates")
	}
	prune(t, pool, cutoff, 10_000, 1)
	check(t, tx.Commit(ctx))
	l.assert(t, "SELECT count(*)=2 AND bool_or(id=$1 AND state='completed') AND bool_or(id=$2 AND state='available') FROM app.river_job", held, retry)
	prune(t, pool, cutoff, 10_000, 1)
	l.assert(t, "SELECT count(*)=1 AND bool_and(id=$1 AND state='available') FROM app.river_job", retry)
}

type pruneReply struct {
	result int
	err    error
}

func startPrune(ctx context.Context, pool *pgxpool.Pool) <-chan pruneReply {
	reply := make(chan pruneReply, 1)
	go func() {
		result, err := maintenance.PruneDraftChecks(ctx, pool, cutoffTime(), 10_000)
		reply <- pruneReply{result, err}
	}()
	return reply
}

func (l *lab) pruneCanceled(t *testing.T) {
	l.completedChecks(t, 1)
	cfg := l.c.Config("orders_cleanup")
	cfg.LockTimeoutMillis = 2000
	cfg.StatementTimeoutMillis = 3000
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewJobCleanupPool(ctx, "orders", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	tx, err := l.db.Begin(ctx)
	check(t, err)
	defer rollback(t, tx)
	_, err = tx.Exec(ctx, "LOCK app.river_job IN EXCLUSIVE MODE")
	check(t, err)
	reply := startPrune(ctx, pool)
	l.await(t, `SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND relation='app.river_job'::regclass
		AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	cancel()
	got := <-reply
	if !errors.Is(got.err, context.Canceled) || got.result != 0 {
		t.Fatalf("canceled prune = %+v, %v", got.result, got.err)
	}
	check(t, tx.Rollback(t.Context()))
	l.assert(t, "SELECT count(*)=1 FROM app.river_job")
	prune(t, pool, cutoffTime(), 10_000, 1)
}

func (l *lab) pruneLostCommit(t *testing.T) {
	l.completedChecks(t, 1)
	gate := l.c.Gate(t, "orders_cleanup")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewJobCleanupPool(ctx, "orders", gate.Config)
	check(t, err)
	t.Cleanup(pool.Close)
	other := l.operator
	unblock := l.blockCommit(t)
	reply := startPrune(ctx, pool)
	l.await(t, `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='orders_cleanup'
		AND lower(query)='commit' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	prune(t, other, cutoffTime(), 10_000, 0)
	l.assert(t, "SELECT count(*)=1 FROM app.river_job")
	gate.Hold()
	unblock()
	gate.Wait(t)
	l.assert(t, "SELECT count(*)=0 FROM app.river_job")
	gate.Drop()
	got := <-reply
	if !errors.Is(got.err, postgres.ErrCommitUnknown) || got.result != 0 {
		t.Fatalf("lost commit = %+v, %v", got.result, got.err)
	}
	prune(t, other, cutoffTime(), 10_000, 0)
}
