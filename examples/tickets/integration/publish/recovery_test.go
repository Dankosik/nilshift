//go:build integration

package publish_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/examples/tickets/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
)

func run(ctx context.Context, pool, work *pgxpool.Pool) error {
	r := jobs.NewRegistry()
	jobs.Register(r, export.Queue, 1, river.WorkFunc(worker.Exports(work).Generate))
	return jobs.Run(ctx, pool, r)
}

func child(t *testing.T, raw string) {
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
	tickettest.Check(t, run(ctx, pool, pool))
}

func (l *lab) start(t *testing.T) *probe.Process {
	t.Helper()
	cfg := l.cluster.Config("tickets_worker")
	cfg.LockTimeoutMillis = 5000
	cfg.StatementTimeoutMillis = 6000
	raw, err := json.Marshal(cfg)
	tickettest.Check(t, err)
	return probe.StartProcess(t, probe.ProcessConfig{
		Env:    append(os.Environ(), "TICKET_EXPORT_CHILD="+string(raw)),
		Stderr: os.Stderr,
	}, os.Args[0], "-test.run=^TestExportPublication$")
}

func (l *lab) crash(t *testing.T) {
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
	tickettest.Check(t, fresh.QueryRow(t.Context(), `SELECT generation=1 AND status='pending'
		AND result_bytes IS NULL AND finalized_at IS NULL FROM app.ticket_exports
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

func (l *lab) traced(t *testing.T, hook queryHook) *pgxpool.Pool {
	t.Helper()
	config := l.pool.Config()
	config.ConnConfig.RuntimeParams["lock_timeout"] = "4s"
	config.ConnConfig.RuntimeParams["statement_timeout"] = "5s"
	config.ConnConfig.Tracer = hook
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func (l *lab) publicationBarrier(t *testing.T) (*pgxpool.Pool, <-chan struct{}, func()) {
	t.Helper()
	ready, release := make(chan struct{}), make(chan struct{})
	begins := 0
	pool := l.traced(t, func(_ *pgx.Conn, sql string) {
		if sql == "begin" {
			begins++
			if begins == 2 {
				close(ready)
				select {
				case <-release:
				case <-t.Context().Done():
				}
			}
		}
	})
	return pool, ready, func() { close(release) }
}

func (l *lab) pausedRiver(t *testing.T) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	pool, ready, release := l.publicationBarrier(t)
	done := make(chan error, 1)
	go func() { done <- run(ctx, l.pool, pool) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	select {
	case <-ready:
		return release
	case <-ctx.Done():
		t.Fatal("no publication after snapshot")
	}
	return nil
}

func diagnostics(t *testing.T) *probe.SyncBuffer {
	t.Helper()
	var logs probe.SyncBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &logs
}

func (l *lab) lateReturn(t *testing.T) {
	logs := diagnostics(t)
	job := l.enqueue(t, "open")
	releaseA := l.pausedRiver(t)
	l.exec(t, `UPDATE app.tickets SET title='second' WHERE tenant_id=$1 AND ticket_id=2`, tickettest.TenantID)
	l.exec(t, `UPDATE app.river_job SET state='available' WHERE id=$1`, job.ID)
	releaseB := l.pausedRiver(t)
	releaseA()
	pgtest.AwaitSQL(t, l.admin, 5*time.Second, 10*time.Millisecond,
		`SELECT j.state='completed' AND e.status='pending' AND e.generation=2
			AND e.lease_until>clock_timestamp() AND e.result_bytes IS NULL
			FROM app.ticket_exports e JOIN app.river_job j ON j.id=e.river_job_id WHERE j.id=$1`, job.ID)
	if !strings.Contains(logs.String(), "reason=superseded") || strings.Contains(logs.String(), "Delivery") {
		t.Fatal("expected a safe rejection diagnostic")
	}
	releaseB()
	pgtest.AwaitSQL(t, l.admin, 5*time.Second, 10*time.Millisecond, `SELECT status='succeeded' FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
	l.success(t, job, "ticket_id,status,title\n2,open,second\n", 2)
	l.exec(t, `UPDATE app.tickets SET title='Delivery' WHERE tenant_id=$1 AND ticket_id=2`, tickettest.TenantID)
}
