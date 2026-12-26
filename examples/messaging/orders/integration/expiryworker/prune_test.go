//go:build integration

package expiryworker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/orders/maintenance"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

func approvedChecks() jobs.PruneOptions {
	return jobs.PruneOptions{
		Mode:                       jobs.PruneExecute,
		ApprovedFinalizationCutoff: time.Now().UTC().Truncate(time.Microsecond).Add(-24 * time.Hour),
		BatchSize:                  10_000,
	}
}

func prune(t *testing.T, pool *pgxpool.Pool, options jobs.PruneOptions) jobs.PruneResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, err := maintenance.PruneDraftChecks(ctx, pool, options)
	check(t, err)
	return result
}

func requireDeleted(t *testing.T, result jobs.PruneResult, expected int) {
	t.Helper()
	if result.Mode != jobs.PruneExecute || result.Outcome != "ok" || result.DeletedCount == nil || *result.DeletedCount != expected ||
		result.LastSuccessAt == nil || result.LastSuccessAt.Location() != time.UTC || result.DurationSeconds <= 0 {
		t.Fatalf("want %d confirmed deletions, got %+v", expected, result)
	}
}

func (l *lab) pruneChecks(t *testing.T) {
	pool := workerPool(t, l.c.Config("orders_worker"))
	opts := approvedChecks()
	opts.BatchSize = 1
	l.exec(t, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, finalized_at)
		SELECT 'order_draft_expiry_v1','default','{}',1,s::app.river_job_state,
			CASE WHEN s IN ('completed','cancelled','discarded') THEN $1::timestamptz - age END
		FROM (VALUES ('completed', interval '2 hours'), ('completed', interval '1 microsecond'), ('completed', interval '0'),
			('completed', interval '-1 second'), ('cancelled', interval '2 hours'), ('discarded', interval '2 hours'),
			('scheduled',null),('available',null),('running',null),('retryable',null),('pending',null)) j(s,age)`, opts.ApprovedFinalizationCutoff)
	l.exec(t, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, finalized_at) VALUES
		('order_draft_expiry_v1','other','{}',1,'completed',$1),
		('other','default','{}',1,'completed',$1),
		('publish_event_v1','publish','{}',1,'completed',$1)`, opts.ApprovedFinalizationCutoff.Add(-time.Hour))
	if result := prune(t, pool, jobs.PruneOptions{}); result.Outcome != "skipped" {
		t.Fatalf("off = %+v", result)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, invalid := range []jobs.PruneOptions{
		{Mode: jobs.PruneExecute, BatchSize: 1},
		{Mode: jobs.PruneExecute, ApprovedFinalizationCutoff: opts.ApprovedFinalizationCutoff, BatchSize: 10001},
	} {
		if _, err := maintenance.PruneDraftChecks(ctx, pool, invalid); !errors.Is(err, jobs.ErrPruneConfig) {
			t.Fatalf("invalid request error = %v", err)
		}
	}
	opts.Mode = jobs.PrunePreview
	result := prune(t, pool, opts)
	if result.Mode != jobs.PrunePreview || result.Outcome != "ok" || result.DeletedCount != nil || result.LastSuccessAt != nil ||
		*result.EligibleCount != 2 || *result.NonCompletedCount != 7 || *result.NotDueCount != 2 || *result.OldestEligibleSeconds != 7200 {
		t.Fatalf("preview = %+v", result)
	}
	l.assert(t, "SELECT count(*)=14 FROM app.river_job")
	opts.Mode = jobs.PruneExecute
	requireDeleted(t, prune(t, pool, opts), 1)
	l.assert(t, "SELECT count(*)=13 FROM app.river_job")
	requireDeleted(t, prune(t, pool, opts), 1)
	requireDeleted(t, prune(t, pool, opts), 0)
	l.assert(t, `SELECT count(*)=12 AND count(*) FILTER (WHERE kind='order_draft_expiry_v1' AND queue='default'
		AND state='completed' AND finalized_at < $1)=0 FROM app.river_job`, opts.ApprovedFinalizationCutoff)
	opts.Mode = jobs.PrunePreview
	if result := prune(t, pool, opts); *result.EligibleCount != 0 || result.OldestEligibleSeconds != nil {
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
	pool := workerPool(t, l.c.Config("orders_worker"))
	ctx := t.Context()
	tx, err := pool.Begin(ctx)
	check(t, err)
	defer rollback(t, tx)
	var held, retry int64
	check(t, tx.QueryRow(ctx, "SELECT id FROM app.river_job ORDER BY id LIMIT 1 FOR UPDATE").Scan(&held))
	check(t, tx.QueryRow(ctx, "SELECT max(id) FROM app.river_job").Scan(&retry))
	_, err = l.client.JobRetryTx(ctx, tx, retry)
	check(t, err)
	opts := approvedChecks()
	opts.Mode = jobs.PrunePreview
	if result := prune(t, pool, opts); *result.EligibleCount != 3 {
		t.Fatal("preview hid locked candidates")
	}
	opts.Mode = jobs.PruneExecute
	requireDeleted(t, prune(t, pool, opts), 1)
	check(t, tx.Commit(ctx))
	l.assert(t, `SELECT count(*)=2 AND bool_or(id=$1 AND state='completed') AND bool_or(id=$2 AND state='available')
		FROM app.river_job`, held, retry)
	requireDeleted(t, prune(t, pool, opts), 1)
	l.assert(t, "SELECT count(*)=1 AND bool_and(id=$1 AND state='available') FROM app.river_job", retry)
}

type pruneReply struct {
	result jobs.PruneResult
	err    error
}

func startPrune(ctx context.Context, pool *pgxpool.Pool) <-chan pruneReply {
	reply := make(chan pruneReply, 1)
	go func() {
		result, err := maintenance.PruneDraftChecks(ctx, pool, approvedChecks())
		reply <- pruneReply{result, err}
	}()
	return reply
}

func (l *lab) pruneCanceled(t *testing.T) {
	l.completedChecks(t, 1)
	cfg := l.c.Config("orders_worker")
	cfg.LockTimeoutMillis = 2000
	cfg.StatementTimeoutMillis = 3000
	pool := workerPool(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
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
	if !errors.Is(got.err, context.Canceled) || got.result.Outcome != "canceled" || got.result.DeletedCount != nil || got.result.LastSuccessAt != nil {
		t.Fatalf("canceled prune = %+v, %v", got.result, got.err)
	}
	check(t, tx.Rollback(t.Context()))
	l.assert(t, "SELECT count(*)=1 FROM app.river_job")
	requireDeleted(t, prune(t, pool, approvedChecks()), 1)
}

func (l *lab) pruneLostCommit(t *testing.T) {
	l.completedChecks(t, 1)
	gate := l.c.Gate(t, "orders_worker")
	pool := workerPool(t, gate.Config)
	other := workerPool(t, l.c.Config("orders_worker"))
	unblock := l.blockCommit(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reply := startPrune(ctx, pool)
	l.await(t, waitingCommit)
	requireDeleted(t, prune(t, other, approvedChecks()), 0)
	l.assert(t, "SELECT count(*)=1 FROM app.river_job")
	gate.Hold()
	unblock()
	gate.Wait(t)
	l.assert(t, "SELECT count(*)=0 FROM app.river_job")
	gate.Drop()
	got := <-reply
	if !errors.Is(got.err, postgres.ErrCommitUnknown) || got.result.Outcome != "unknown" || got.result.DeletedCount != nil || got.result.LastSuccessAt != nil {
		t.Fatalf("lost commit = %+v, %v", got.result, got.err)
	}
	requireDeleted(t, prune(t, other, approvedChecks()), 0)
}
