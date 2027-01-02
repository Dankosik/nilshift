//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/export"
	"example.com/backend/tests/integration/tickets/worker"
)

func runExportWorker(ctx context.Context, pool *pgxpool.Pool) error {
	r := jobs.NewRegistry()
	r.SetStopBudget(time.Second, 3*time.Second)
	r.RequireLocalCompletion()
	jobs.Register(r, export.Queue, 1, river.WorkFunc(worker.Exports(pool).Generate))
	return jobs.Run(ctx, pool, r)
}

func publishChild(t *testing.T, raw string) {
	t.Helper()
	var cfg postgres.Config
	tickettest.Check(t, json.Unmarshal([]byte(raw), &cfg))
	ctx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	start, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(start, "tickets", cfg)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	tickettest.Check(t, runExportWorker(ctx, pool))
}

func (l *publishLab) start(t *testing.T) *probe.Process {
	t.Helper()
	cfg := l.cluster.Config("tickets_worker")
	cfg.LockTimeoutMillis = 5000
	cfg.StatementTimeoutMillis = 6000
	raw, err := json.Marshal(cfg)
	tickettest.Check(t, err)
	return probe.StartProcess(t, probe.ProcessConfig{
		Env:    append(os.Environ(), "TICKET_EXPORT_CHILD="+string(raw)),
		Stderr: os.Stderr,
	}, os.Args[0], "-test.run=^TestExportPublicationChild$")
}

func (l *publishLab) crash(t *testing.T) {
	job := l.enqueue(t, "closed")
	locker := tickettest.Connect(t, l.cluster.AdminDSN("tickets"))
	_, err := locker.Exec(t.Context(), `BEGIN; SELECT 1 FROM app.ticket_members FOR UPDATE`)
	tickettest.Check(t, err)
	first := l.start(t)
	pgtest.AwaitSQLWhileRunning(t, l.admin, first, 10*time.Second, 10*time.Millisecond,
		`SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename='tickets_worker'
			AND query LIKE '%ticket_members%' AND $1=ANY(pg_blocking_pids(pid)))`, locker.PgConn().PID())
	tickettest.Check(t, first.Kill())
	if _, ok := errors.AsType[*exec.ExitError](first.Wait()); !ok {
		t.Fatal("expected worker to be killed during publication")
	}
	_, err = locker.Exec(t.Context(), "ROLLBACK")
	tickettest.Check(t, err)
	fresh := tickettest.Connect(t, l.cluster.AdminDSN("tickets"))
	var pending bool
	tickettest.Check(t, fresh.QueryRow(t.Context(), `SELECT status='pending'
		AND result_bytes IS NULL AND finalized_at IS NULL FROM app.export_runs
		WHERE river_job_id=$1 FOR UPDATE`, job.ID).Scan(&pending))
	if !pending {
		t.Fatal("crash exposed partial publication")
	}
	l.exec(t, `UPDATE app.river_job SET attempted_at=now()-interval '2 minutes' WHERE id=$1`, job.ID)
	l.exec(t, "UPDATE app.river_leader SET expires_at=now()")
	second := l.start(t)
	pgtest.AwaitSQLWhileRunning(t, l.admin, second, 30*time.Second, 20*time.Millisecond,
		`SELECT state='completed' AND attempt=2 FROM app.river_job WHERE id=$1`, job.ID)
	l.success(t, job, tickettest.ClosedCSV, 2)
	tickettest.Check(t, second.Stop())
}

type queryHook func(*pgx.Conn, string)

func (f queryHook) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	f(conn, q.SQL)
	return ctx
}

func (queryHook) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (l *publishLab) slowPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	config := l.pool.Config()
	config.ConnConfig.RuntimeParams["lock_timeout"] = "4s"
	config.ConnConfig.RuntimeParams["statement_timeout"] = "5s"
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func (l *publishLab) lateReturn(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "open"))
	release := l.hold(t, job)
	l.exec(t, `UPDATE app.river_job SET state='completed', finalized_at=now() WHERE id=$1`, job.ID)
	if err := <-release(); !errors.Is(err, jobs.ErrAttempt) {
		t.Fatalf("late publication: %v", err)
	}
	l.assert(t, `SELECT status='pending' AND result_bytes IS NULL FROM app.export_runs WHERE river_job_id=$1`, job.ID)
	tickettest.Check(t, worker.Exports(l.pool).Reconcile(t.Context(), nil))
	l.assert(t, `SELECT status='failed' AND failure_code='execution_lost' AND result_bytes IS NULL
		FROM app.export_runs WHERE river_job_id=$1`, job.ID)
}
