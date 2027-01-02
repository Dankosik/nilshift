//go:build integration

package integration_test

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exports/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/export"
	"example.com/backend/tests/integration/tickets/worker"
)

type reconcileLab struct {
	cluster *pgtest.Cluster
	db      *pgx.Conn
	pool    *pgxpool.Pool
	diag    *pgx.Conn
}

func (l *reconcileLab) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := l.db.Exec(t.Context(), query, args...)
	tickettest.Check(t, err)
}

func assertSQL(t *testing.T, db *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	tickettest.Check(t, db.QueryRow(t.Context(), query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", query)
	}
}

func testTicketReconciliation(t *testing.T, c *pgtest.Cluster) {
	db := tickettest.Connect(t, c.AdminDSN("tickets"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "tickets", c.Config("tickets_worker"))
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	l := &reconcileLab{cluster: c, db: db, pool: pool, diag: pgtest.DiagnosticReader(t, db, "river_backlog.sql", "tests/diagnostics/sql/ticket_exports.sql", "export_runs.sql")}
	t.Run("access", l.access)
	t.Run("cancel_after_scan", l.cancelAfterScan)
	t.Run("live_export_access", l.liveExportAccess)
	t.Run("job_identity_and_continuation", l.continuation)
	t.Run("progress_past_locks_and_retries", l.progress)
	t.Run("cancel_with_lost_commit_reply", func(t *testing.T) { l.interrupt(t, false) })
	t.Run("interrupt_cleanup", func(t *testing.T) { l.interrupt(t, true) })
	t.Run("cleanup", l.cleanup)
	t.Run("cleanup_during_scan_failure", l.cleanupDuringScanFailure)
	t.Run("drain_during_publication", l.drain)
	t.Run("last_attempt_crash", l.crash)
}

type cancelAfterCommit func()

func (cancelAfterCommit) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (cancel cancelAfterCommit) TraceQueryEnd(_ context.Context, _ *pgx.Conn, end pgx.TraceQueryEndData) {
	if end.CommandTag.String() == "COMMIT" {
		cancel()
	}
}

func (l *reconcileLab) cancelAfterScan(t *testing.T) {
	l.seed(t, 1)
	l.exec(t, "DELETE FROM app.river_job")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := l.pool.Config()
	cfg.ConnConfig.Tracer = cancelAfterCommit(cancel)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	tickettest.Check(t, err)
	defer pool.Close()
	if err := worker.Exports(pool).Reconcile(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted before cleanup: %v", err)
	}
	assertSQL(t, l.db, "SELECT failure_code='execution_lost' FROM app.export_runs")
}

func (l *reconcileLab) interrupt(t *testing.T, cleanup bool) {
	l.seed(t, 1)
	trigger := "CONSTRAINT TRIGGER pause_failure AFTER UPDATE ON app.export_runs DEFERRABLE INITIALLY DEFERRED"
	if cleanup {
		l.exec(t, `UPDATE app.export_runs SET status='succeeded', created_at=now()-interval '2 days',
			snapshot_at=now()-interval '2 days', finalized_at=now()-interval '2 days',
			expires_at=now()-interval '1 day', result_bytes='x',size_bytes=1`)
		trigger = "TRIGGER pause_failure BEFORE UPDATE ON app.export_runs"
	}
	l.exec(t, `DELETE FROM app.river_job;
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
			VALUES ('reconcile_exports','ticket_exports','{}',1);
		CREATE FUNCTION app.pause_failure() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(750);
			RETURN NEW;
		END;
		$$;
		CREATE `+trigger+` FOR EACH ROW EXECUTE FUNCTION app.pause_failure();
		SELECT pg_advisory_lock(750)`)
	t.Cleanup(func() {
		ctx, done := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer done()
		if _, err := l.db.Exec(ctx, `SELECT pg_advisory_unlock_all(); DROP TRIGGER pause_failure ON app.export_runs; DROP FUNCTION app.pause_failure()`); err != nil {
			t.Error(err)
		}
	})
	gate := l.cluster.Gate(t, "tickets_worker")
	gate.Config.LockTimeoutMillis, gate.Config.StatementTimeoutMillis = 5000, 6000
	startup, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	pool, err := postgres.NewWorkerPool(startup, "tickets", gate.Config)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	registry := jobs.NewRegistry()
	jobs.Register(registry, export.Queue, 1, river.WorkFunc(worker.Exports(pool).Reconcile))
	run, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = jobs.Run(run, l.pool, registry)
	}()
	defer func() {
		cancel()
		gate.Drop()
		<-done
	}()
	pgtest.AwaitSQL(t, l.db, 15*time.Second, 10*time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='tickets_worker'
			AND (lower(query)='commit' OR query LIKE '%SET result_bytes=NULL%')
			AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	if cleanup {
		cancel()
		<-done
		tickettest.Check(t, runErr)
		assertSQL(t, l.db, `SELECT state='available' AND attempt=0 AND coalesce(cardinality(errors),0)=0 FROM app.river_job`)
		assertSQL(t, l.db, `SELECT result_bytes IS NOT NULL AND cleaned_at IS NULL FROM app.export_runs`)
		return
	}
	gate.Hold()
	l.exec(t, `SELECT pg_advisory_unlock(750)`)
	gate.Wait(t)
	assertSQL(t, l.db, `SELECT failure_code='execution_lost' FROM app.export_runs`)
	cancel()
	<-done
	tickettest.Check(t, runErr)
	assertSQL(t, l.db, `SELECT errors[1]->>'error'='job_commit_unknown' AND attempt=1 FROM app.river_job`)
}

func (l *reconcileLab) blockPublication(t *testing.T) (*probe.Process, pgx.Tx) {
	t.Helper()
	l.seed(t, 1)
	l.exec(t, `UPDATE app.river_job SET max_attempts=1,state='scheduled',scheduled_at=now()+interval '1 hour'`)
	cfg := l.cluster.Config("tickets_worker")
	cfg.WriteLockTimeoutMillis, cfg.WriteStatementTimeoutMillis = 5000, 6000
	p := tickettest.StartWorker(t, cfg)
	pgtest.AwaitSQLWhileRunning(t, l.db, p, 30*time.Second, 25*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.river_leader l JOIN app.river_job j ON j.attempted_by[1]=l.leader_id
		WHERE l.expires_at>now() AND j.state='completed' AND j.kind='reconcile_exports')`)
	holder := tickettest.Connect(t, l.cluster.AdminDSN("tickets"))
	tx, err := holder.Begin(t.Context())
	tickettest.Check(t, err)
	_, err = tx.Exec(t.Context(), `SELECT FROM app.ticket_members FOR UPDATE`)
	tickettest.Check(t, err)
	l.exec(t, `UPDATE app.river_job SET state='available',scheduled_at=now() WHERE id=1`)
	pgtest.AwaitSQLWhileRunning(t, holder, p, 15*time.Second, 10*time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='tickets_worker' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	assertSQL(t, l.diag, `SELECT job_state='running' AND attempt=max_attempts AND status='pending'
		FROM diagnostics.export_runs`)
	return p, tx
}

func (l *reconcileLab) drain(t *testing.T) {
	p, tx := l.blockPublication(t)
	l.scan(t)
	assertSQL(t, l.diag, `SELECT job_state='running' AND status='pending' FROM diagnostics.export_runs`)
	tickettest.Check(t, p.Signal(syscall.SIGTERM))
	tickettest.Check(t, tx.Commit(t.Context()))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	tickettest.Check(t, p.WaitContext(ctx))
	l.scan(t)
	assertSQL(t, l.db, `SELECT status='succeeded' AND result_bytes=$1 AND EXISTS (SELECT FROM app.river_job WHERE id=river_job_id AND state='completed') FROM app.export_runs`, []byte(tickettest.ClosedCSV))
}

func (l *reconcileLab) crash(t *testing.T) {
	first, tx := l.blockPublication(t)
	tickettest.Check(t, first.Kill())
	exit, ok := errors.AsType[*exec.ExitError](first.Wait())
	if !ok {
		t.Fatal("worker did not exit on SIGKILL")
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
		t.Fatal("expected SIGKILL")
	}
	tickettest.Check(t, tx.Commit(t.Context()))
	l.exec(t, `UPDATE app.river_job SET attempted_at=now()-interval '2 minutes' WHERE id=1`)
	l.exec(t, `UPDATE app.river_leader SET expires_at=now()-interval '1 second'`)
	assertSQL(t, l.diag, `SELECT NOT leader_present
		AND pending_for>interval '15 seconds' AND attempt_age>interval '15 seconds'
		AND job_state='running' AND status='pending'
		FROM diagnostics.river_leader CROSS JOIN diagnostics.export_runs`)
	second := tickettest.StartWorker(t, l.cluster.Config("tickets_worker"))
	pgtest.AwaitSQLWhileRunning(t, l.db, second, 45*time.Second, 50*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.river_job j JOIN app.export_runs e ON j.id=e.river_job_id
		CROSS JOIN app.river_leader l WHERE l.expires_at>now() AND j.attempted_by[1]<>l.leader_id
			AND j.state='discarded' AND j.attempt=1 AND e.failure_code='attempts_exhausted'
			AND EXISTS (SELECT FROM app.river_job r WHERE r.kind='reconcile_exports'
				AND r.attempted_by[1]=l.leader_id AND r.state='completed' AND r.finalized_at>=e.finalized_at))`)
	tickettest.Check(t, second.Stop())
	l.exec(t, `CREATE TEMP TABLE resolved AS SELECT * FROM app.export_runs`)
	l.scan(t)
	assertSQL(t, l.db, `SELECT count(*)=1 AND bool_and(e=r AND e.status='failed' AND e.result_bytes IS NULL)
		FROM app.export_runs e JOIN resolved r USING(export_id)`)
	assertSQL(t, l.db, `SELECT count(*)=1 FROM app.river_job WHERE kind='generate_export'`)
	assertSQL(t, l.diag, `SELECT status='failed' AND failure_code='attempts_exhausted' AND job_state='discarded'
		AND pending_for IS NULL FROM diagnostics.export_runs`)
}

func (l *reconcileLab) liveExportAccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	signals := make(chan func(context.Context) bool, 1)
	runner := jobs.Runner{BeforeIntake: func(_ context.Context, signal func(context.Context) bool) error {
		signals <- signal
		return nil
	}}
	done := make(chan error, 1)
	go func() {
		done <- runner.RunWithPool(ctx, l.pool, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
			return worker.Assemble(startup, pool, jobs.Config{}, life)
		})
	}()
	var ready func(context.Context) bool
	select {
	case err := <-done:
		t.Fatalf("worker stopped before readiness: %v", err)
	case ready = <-signals:
	}
	defer func() {
		cancel()
		tickettest.Check(t, <-done)
	}()
	for !ready(ctx) {
		select {
		case <-ctx.Done():
			t.Fatal("worker never became ready")
		case <-time.After(10 * time.Millisecond):
		}
	}
	l.exec(t, "REVOKE UPDATE(cleaned_at) ON app.export_runs FROM tickets_worker")
	allowed := ready(ctx)
	l.exec(t, "GRANT UPDATE(cleaned_at) ON app.export_runs TO tickets_worker")
	if allowed || !ready(ctx) {
		t.Fatal("readiness did not follow export storage privileges")
	}
}

func (l *reconcileLab) access(t *testing.T) {
	l.seed(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l.exec(t, `REVOKE SELECT ON app.tickets FROM tickets_worker;
		GRANT SELECT(tenant_id,ticket_id,status) ON app.tickets TO tickets_worker`)
	err := worker.CheckAccess(ctx, l.pool)
	l.exec(t, `GRANT SELECT(title) ON app.tickets TO tickets_worker`)
	if !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("missing title grant: %v", err)
	}
	l.exec(t, "REVOKE UPDATE(cleaned_at) ON app.export_runs FROM tickets_worker")
	registry, err := worker.Assemble(ctx, l.pool, jobs.Config{}, nil)
	tickettest.Check(t, err)
	err = jobs.Run(ctx, l.pool, registry)
	l.exec(t, "GRANT UPDATE(cleaned_at) ON app.export_runs TO tickets_worker")
	if !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("missing cleanup grant: %v", err)
	}
	l.exec(t, "ALTER TABLE app.river_job DISABLE TRIGGER job_attempt_guard")
	err = jobs.Run(ctx, l.pool, registry)
	l.exec(t, "ALTER TABLE app.river_job ENABLE TRIGGER job_attempt_guard")
	if !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("disabled attempt guard: %v", err)
	}
	assertSQL(t, l.db, `SELECT state='available' AND attempt=0 FROM app.river_job`)
	assertSQL(t, l.diag, `SELECT oldest_due IS NOT NULL AND job_count=1 FROM diagnostics.river_backlog`)
	for _, query := range []string{"SELECT result_bytes FROM app.export_runs", "SELECT args FROM app.river_job", "SELECT intent FROM app.request_receipt"} {
		if _, err := l.diag.Exec(t.Context(), query); !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("operator access %s: %v", query, err)
		}
	}
	assertSQL(t, l.diag, `SELECT NOT has_table_privilege('diagnostics.export_runs','UPDATE,INSERT,DELETE')`)
}

func (l *reconcileLab) cleanup(t *testing.T) {
	l.seed(t, 2)
	l.exec(t, `UPDATE app.river_job SET metadata='{"token":"private-canary"}';
		INSERT INTO app.request_receipt
		(tenant_id,principal_id,operation,idempotency_key,comparison_version,intent,response_version,http_status,response)
		SELECT tenant_id,user_id,'start',gen_random_uuid(),1,'{}',1,202,jsonb_build_object('export_id',export_id)
		FROM app.export_runs`)
	first := tickettest.StartWorker(t, l.cluster.Config("tickets_worker"))
	pgtest.AwaitSQLWhileRunning(t, l.db, first, 30*time.Second, 20*time.Millisecond, `SELECT count(*)=2
		FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
		WHERE e.status='succeeded' AND j.state='completed' AND e.result_bytes=$1
		AND EXISTS (SELECT FROM app.river_job WHERE kind='reconcile_exports' AND state='completed')`, []byte(tickettest.ClosedCSV))
	assertSQL(t, l.db, `SELECT bool_and(max_attempts=1) FROM app.river_job WHERE kind='reconcile_exports'`)
	tickettest.Check(t, first.Stop())
	if strings.Contains(first.Output(), probe.Marker) || strings.Contains(first.Output(), "Login, again") || strings.Contains(first.Output(), "private-canary") {
		t.Fatal("worker output contains private data")
	}
	l.scan(t)
	assertSQL(t, l.db, `SELECT count(*)=2 FROM app.export_runs WHERE result_bytes IS NOT NULL`)
	var id string
	tickettest.Check(t, l.db.QueryRow(t.Context(), `SELECT export_id FROM app.export_runs WHERE river_job_id=1`).Scan(&id))
	tickettest.Expire(t, l.db, id)
	assertSQL(t, l.diag, `SELECT cleanup_overdue>interval '0' AND NOT premature_loss
		AND NOT to_jsonb(d) ?| array['args','intent','metadata','result_bytes','input']
		AND to_jsonb(d)::text NOT LIKE '%'||encode($1,'hex')||'%'
		AND to_jsonb(d)::text NOT LIKE '%private-canary%' AND to_jsonb(d)::text NOT LIKE '%closed%'
		FROM diagnostics.export_runs d WHERE river_job_id=1`, []byte(tickettest.ClosedCSV))
	l.exec(t, `CREATE TEMP TABLE expired AS SELECT * FROM app.export_runs WHERE river_job_id=1`)
	l.scan(t)
	l.scan(t)
	assertSQL(t, l.diag, `SELECT cleanup_overdue IS NULL AND NOT premature_loss FROM diagnostics.export_runs WHERE river_job_id=1`)
	assertSQL(t, l.db, `SELECT count(*)=2 AND bool_and(e.status='succeeded' AND e.size_bytes=$1)
		AND bool_and(CASE WHEN river_job_id=1 THEN e.result_bytes IS NULL AND e.cleaned_at IS NOT NULL
			ELSE e.result_bytes IS NOT DISTINCT FROM $2 END)
		FROM app.export_runs e JOIN app.request_receipt r ON r.response->>'export_id'=e.export_id::text`,
		len(tickettest.ClosedCSV), []byte(tickettest.ClosedCSV))
	assertSQL(t, l.db, `SELECT (to_jsonb(e)-'result_bytes'-'cleaned_at')=(to_jsonb(x)-'result_bytes'-'cleaned_at')
		FROM app.export_runs e JOIN expired x USING(export_id)`)
}

func (l *reconcileLab) cleanupDuringScanFailure(t *testing.T) {
	l.seed(t, 2)
	l.exec(t, `UPDATE app.export_runs SET status='succeeded', created_at=now()-interval '2 days',
		snapshot_at=now()-interval '2 days', finalized_at=now()-interval '2 days',
		expires_at=now()-interval '1 day', result_bytes='x',size_bytes=1 WHERE river_job_id=1;
		DELETE FROM app.river_job WHERE id=2;
		REVOKE UPDATE(failure_code) ON app.export_runs FROM tickets_worker`)
	err := worker.Exports(l.pool).Reconcile(t.Context(), nil)
	l.exec(t, "GRANT UPDATE(failure_code) ON app.export_runs TO tickets_worker")
	if !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("expected scan failure: %v", err)
	}
	assertSQL(t, l.db, `SELECT status='succeeded' AND result_bytes IS NULL AND cleaned_at>=expires_at FROM app.export_runs WHERE river_job_id=1`)
	assertSQL(t, l.db, `SELECT status='pending' FROM app.export_runs WHERE river_job_id=2`)
}

func (l *reconcileLab) progress(t *testing.T) {
	const n = exportworker.DefaultBatchSize
	l.seed(t, 3*n+1)
	l.exec(t, `UPDATE app.river_job SET state='retryable',attempt=1,scheduled_at=now()+interval '1 hour' WHERE id<=$1`, n)
	l.exec(t, `UPDATE app.river_job SET state='completed',finalized_at=now() WHERE id>$1`, n)
	tx, err := l.db.Begin(t.Context())
	tickettest.Check(t, err)
	defer func() { _ = postgres.Rollback(t.Context(), tx) }()
	_, err = tx.Exec(t.Context(), `SELECT FROM app.export_runs WHERE river_job_id=$1 FOR UPDATE`, n+2)
	tickettest.Check(t, err)
	_, err = tx.Exec(t.Context(), `SELECT FROM app.river_job WHERE id BETWEEN $1 AND $2 FOR UPDATE`, n+3, 2*n+2)
	tickettest.Check(t, err)
	l.scan(t)
	assertSQL(t, l.db, `SELECT count(*) FILTER(WHERE status='failed')=$1
		AND bool_and(status='failed' AND failure_code='execution_lost') FILTER(WHERE river_job_id=$1+1 OR river_job_id>2*$1+2)
		AND bool_and(status='pending') FILTER(WHERE river_job_id<=$1 OR river_job_id BETWEEN $1+2 AND 2*$1+2)
		FROM app.export_runs`, n)
	tickettest.Check(t, tx.Commit(t.Context()))
	l.scan(t)
	assertSQL(t, l.db, `SELECT count(*) FILTER(WHERE status='failed')=2*$1
		AND bool_and(status='pending') FILTER(WHERE river_job_id<=$1)
		FROM app.export_runs`, n)
	l.scan(t)
	assertSQL(t, l.db, `SELECT count(*) FILTER(WHERE status='failed')=2*$1+1
		AND bool_and(status='pending') FILTER(WHERE river_job_id<=$1) FROM app.export_runs`, n)
}

func (l *reconcileLab) seed(t *testing.T, count int) {
	t.Helper()
	l.exec(t, `TRUNCATE app.export_runs, app.request_receipt, app.river_job RESTART IDENTITY`)
	l.exec(t, `WITH jobs AS (
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
		SELECT 'generate_export','ticket_exports',jsonb_build_object('export_id',gen_random_uuid()),3
		FROM generate_series(1,$1::integer) RETURNING id,args
	)
	INSERT INTO app.export_runs
		(export_id,tenant_id,user_id,intent_version,input,river_job_id,created_at)
	SELECT (args->>'export_id')::uuid,$2,$3,2,jsonb_build_object('filter','{"format":"csv","filters":{"status":"closed"}}'::jsonb,
		'lifetime_us',86400000000,'request',jsonb_build_object('operation','tickets.export.start','key',gen_random_uuid())),id,now()-interval '1 day'+id*interval '1 second'
	FROM jobs`, count, tickettest.TenantID, tickettest.UserID)
}

func (l *reconcileLab) scan(t *testing.T) {
	t.Helper()
	tickettest.Check(t, worker.Exports(l.pool).Reconcile(t.Context(), nil))
}

func (l *reconcileLab) continuation(t *testing.T) {
	l.seed(t, 13)
	l.exec(t, `INSERT INTO app.river_job(kind,queue,args,max_attempts)
			SELECT kind,queue,args,max_attempts FROM app.river_job WHERE id=1;
		DELETE FROM app.river_job WHERE id=1;
		UPDATE app.river_job SET queue='another_queue' WHERE id=2;
		UPDATE app.river_job SET kind='reconcile_exports' WHERE id=3;
		UPDATE app.river_job SET args=(SELECT args FROM app.river_job WHERE id=5) WHERE id=4;
		UPDATE app.river_job SET state='completed', finalized_at=now() WHERE id=6;
		UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE id=7;
		UPDATE app.river_job SET state='discarded', attempt=max_attempts, finalized_at=now() WHERE id IN (8,9);
		UPDATE app.river_job SET args='{}' WHERE id=9;
		UPDATE app.river_job SET state='pending' WHERE id=10;
		UPDATE app.river_job SET state='running', attempt=max_attempts, attempted_at=now()-interval '2 hours' WHERE id=11;
		UPDATE app.river_job SET state='scheduled', scheduled_at=now()+interval '1 hour' WHERE id=12;
		UPDATE app.river_job SET state='retryable', scheduled_at=now()+interval '1 hour', attempt=1 WHERE id=13;`)
	assertSQL(t, l.diag, `SELECT count(*) FILTER(WHERE job_state='missing')=1
		AND count(*) FILTER(WHERE job_state='mismatch')=4
		AND count(*) FILTER(WHERE job_conflict)=9
		AND max(attempt_age)>=interval '2 hours'
		FROM diagnostics.export_runs`)
	l.scan(t)
	assertSQL(t, l.db, `SELECT array_agg(river_job_id ORDER BY river_job_id) FILTER (WHERE status='pending') = '{5,11,12,13}'
		AND array_agg(river_job_id) FILTER (WHERE failure_code='attempts_exhausted') = '{8}'
		AND array_agg(river_job_id ORDER BY river_job_id) FILTER (WHERE failure_code='execution_lost') = '{1,2,3,4,6,7,9,10}'
		FROM app.export_runs`)
}
