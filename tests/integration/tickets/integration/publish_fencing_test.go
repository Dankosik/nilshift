//go:build integration

package integration_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertest"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/exports/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/export"
	"example.com/backend/tests/integration/tickets/worker"
)

func (l *publishLab) async(t *testing.T, w exportworker.Workers[export.Filter], job *river.Job[exportjob.GenerateArgs]) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	wg.Go(func() { done <- w.Generate(rivertest.WorkContext(ctx, l.inserter), job) })
	t.Cleanup(func() { cancel(); wg.Wait() })
	return done
}

func (l *publishLab) hold(t *testing.T, job *river.Job[exportjob.GenerateArgs]) func() <-chan error {
	t.Helper()
	ready, release := make(chan struct{}), make(chan struct{})
	w := worker.Exports(l.pool)
	snapshot := w.Snapshot
	w.Snapshot = func(ctx context.Context, actor exportjob.Actor, f export.Filter, dst io.Writer) (time.Time, error) {
		at, err := snapshot(ctx, actor, f, dst)
		close(ready)
		select {
		case <-release:
			return at, err
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		}
	}
	done := l.async(t, w, job)
	select {
	case <-ready:
		return func() <-chan error { close(release); return done }
	case err := <-done:
		t.Fatalf("no publication: %v", err)
	}
	return nil
}

func (l *publishLab) access(t *testing.T, allowed bool) {
	t.Helper()
	l.exec(t, `UPDATE app.ticket_members SET can_export=$3 WHERE tenant_id=$1 AND user_id=$2`,
		tickettest.TenantID, tickettest.UserID, allowed)
}

func (l *publishLab) wrongJob(t *testing.T) {
	w := worker.Exports(l.pool)
	for _, query := range []string{
		`UPDATE app.river_job SET kind='other' WHERE id=$1`,
		`UPDATE app.river_job SET queue='other' WHERE id=$1`,
		`UPDATE app.river_job SET args=args||'{"unknown":true}' WHERE id=$1`,
		`UPDATE app.river_job SET state='available' WHERE id=$1`,
		`UPDATE app.river_job SET attempted_by=ARRAY['other'] WHERE id=$1`,
		`UPDATE app.river_job SET attempt=attempt+1 WHERE id=$1`,
	} {
		job := l.deliver(t, l.enqueue(t, "open"))
		l.exec(t, query, job.ID)
		tickettest.Check(t, w.Generate(rivertest.WorkContext(t.Context(), l.inserter), job))
		l.assert(t, `SELECT result_bytes IS NULL AND status='pending' FROM app.export_runs WHERE river_job_id=$1`, job.ID)
	}
}

func (l *publishLab) denied(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "closed"))
	l.exec(t, `UPDATE app.ticket_members SET active=false WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.UserID)
	release := l.hold(t, job)
	l.exec(t, `UPDATE app.ticket_members SET active=true WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.UserID)
	tickettest.Check(t, <-release())
	l.assert(t, `SELECT status='failed' AND failure_code='access_revoked' AND result_bytes IS NULL
		FROM app.export_runs WHERE river_job_id=$1`, job.ID)
}

func (l *publishLab) afterWinner(t *testing.T) {
	a := l.deliver(t, l.enqueue(t, "open"))
	release := l.hold(t, a)
	b := l.deliver(t, a)
	tickettest.Check(t, worker.Exports(l.pool).Generate(rivertest.WorkContext(t.Context(), l.inserter), b))
	l.access(t, false)
	if err := <-release(); !errors.Is(err, jobs.ErrAttempt) {
		t.Fatalf("late result after winner: %v", err)
	}
	l.success(t, b, tickettest.OpenCSV, 2)
	l.access(t, true)
}

func (l *publishLab) staleFailure(t *testing.T) {
	a := l.deliver(t, l.enqueue(t, "closed"))
	l.access(t, false)
	releaseA := l.hold(t, a)
	l.access(t, true)
	b := l.deliver(t, a)
	releaseB := l.hold(t, b)
	if err := <-releaseA(); !errors.Is(err, jobs.ErrAttempt) {
		t.Fatalf("superseded failure: %v", err)
	}
	l.assert(t, `SELECT status='pending' AND failure_code IS NULL FROM app.export_runs WHERE river_job_id=$1`, a.ID)
	tickettest.Check(t, <-releaseB())
	l.success(t, b, tickettest.ClosedCSV, 2)
}

func (l *publishLab) staleClaim(t *testing.T) {
	a := l.deliver(t, l.enqueue(t, "open"))
	l.exec(t, `UPDATE app.river_job SET attempt=0,attempted_by=NULL WHERE id=$1`, a.ID)
	b := l.deliver(t, a)
	releaseB := l.hold(t, b)
	w := worker.Exports(l.pool)
	tickettest.Check(t, w.Generate(rivertest.WorkContext(t.Context(), l.inserter), a))
	l.assert(t, `SELECT status='pending' AND result_bytes IS NULL FROM app.export_runs WHERE river_job_id=$1`, a.ID)
	tickettest.Check(t, <-releaseB())
	l.success(t, b, tickettest.OpenCSV, 1)
}

func (l *publishLab) revoke(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "open"))
	release := l.hold(t, job)
	l.access(t, false)
	tickettest.Check(t, <-release())
	l.assert(t, `SELECT status='failed' AND failure_code='access_revoked' AND result_bytes IS NULL
		FROM app.export_runs WHERE river_job_id=$1`, job.ID)
	l.access(t, true)
}

func (l *publishLab) consistentReads(t *testing.T) {
	const grant = "SELECT can_export FROM app.ticket_members WHERE tenant_id=$1 AND user_id=$2"
	read := exportworker.PostgresSnapshot(l.pool, func(ctx context.Context, tx pgx.Tx, a exportjob.Actor, _ export.Filter, _ io.Writer) error {
		l.access(t, false)
		defer l.access(t, true)
		l.assert(t, "SELECT NOT can_export FROM app.ticket_members WHERE tenant_id=$1 AND user_id=$2", a.TenantID, a.UserID)
		var before, after, readOnly bool
		tickettest.Check(t, tx.QueryRow(ctx, "SELECT current_setting('transaction_read_only')::boolean").Scan(&readOnly))
		tickettest.Check(t, tx.QueryRow(ctx, grant, a.TenantID, a.UserID).Scan(&before))
		l.exec(t, `UPDATE app.tickets SET title='mutated' WHERE tenant_id=$1 AND ticket_id=2`, a.TenantID)
		defer l.exec(t, `UPDATE app.tickets SET title='Delivery' WHERE tenant_id=$1 AND ticket_id=2`, a.TenantID)
		var title string
		tickettest.Check(t, tx.QueryRow(ctx, `SELECT title FROM app.tickets WHERE tenant_id=$1 AND ticket_id=2`, a.TenantID).Scan(&title))
		tickettest.Check(t, tx.QueryRow(ctx, grant, a.TenantID, a.UserID).Scan(&after))
		if !readOnly || !before || !after || title != "Delivery" {
			t.Fatalf("read-only=%v grant before=%v after=%v title=%q", readOnly, before, after, title)
		}
		return nil
	})
	at, err := read(t.Context(), exportjob.Actor{TenantID: tickettest.TenantID, UserID: tickettest.UserID}, export.Filter{}, io.Discard)
	tickettest.Check(t, err)
	if at.IsZero() {
		t.Fatal("missing snapshot time")
	}
}

func (l *publishLab) publicationReserve(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "closed"))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	w := worker.Exports(l.pool)
	snapshot := w.Snapshot
	w.Snapshot = func(work context.Context, actor exportjob.Actor, filter export.Filter, dst io.Writer) (time.Time, error) {
		if end, ok := work.Deadline(); !ok || !end.Before(deadline) {
			t.Error("snapshot did not leave time for publication")
		}
		return snapshot(work, actor, filter, dst)
	}
	tickettest.Check(t, w.Generate(rivertest.WorkContext(ctx, l.inserter), job))
	l.success(t, job, tickettest.ClosedCSV, 1)
}

func (l *publishLab) snapshot(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "closed"))
	l.exec(t, `ALTER TABLE app.tickets RENAME TO originals;
		CREATE VIEW app.tickets AS SELECT tenant_id,ticket_id,status,
			CASE WHEN ticket_id=3 THEN (SELECT title FROM pg_advisory_xact_lock(902)) ELSE title END AS title
			FROM app.originals;
		GRANT SELECT ON app.tickets TO tickets_worker;
		SELECT pg_advisory_lock(902)`)
	done := l.async(t, worker.Exports(l.slowPool(t)), job)
	pgtest.AwaitSQL(t, l.admin, 5*time.Second, 10*time.Millisecond,
		`SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename='tickets_worker' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	l.assert(t, `SELECT status='pending' FROM app.export_runs WHERE river_job_id=$1 FOR UPDATE NOWAIT`, job.ID)
	var changed time.Time
	tickettest.Check(t, l.admin.QueryRow(t.Context(), `UPDATE app.originals SET title='new version'
		WHERE tenant_id=$1 AND ticket_id=3 RETURNING clock_timestamp()`, tickettest.TenantID).Scan(&changed))
	l.exec(t, "SELECT pg_advisory_unlock(902)")
	tickettest.Check(t, <-done)
	l.success(t, job, tickettest.ClosedCSV, 1)
	l.assert(t, `SELECT snapshot_at<=$2 FROM app.export_runs WHERE river_job_id=$1`, job.ID, changed)
	l.exec(t, `DROP VIEW app.tickets; ALTER TABLE app.originals RENAME TO tickets`)
	l.exec(t, `UPDATE app.tickets SET title=$2 WHERE tenant_id=$1 AND ticket_id=3`, tickettest.TenantID, "A \"quoted\"\nline")
}

func (l *publishLab) lostReply(t *testing.T, rollback bool) {
	job := l.deliver(t, l.enqueue(t, "open"))
	if rollback {
		l.exec(t, `CREATE FUNCTION app.abort_export() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'abort export'; END $$;
			CREATE CONSTRAINT TRIGGER abort_export AFTER UPDATE ON app.export_runs DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW WHEN (NEW.status='succeeded') EXECUTE FUNCTION app.abort_export()`)
	}
	gate := l.cluster.Gate(t, "tickets_worker")
	baseCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	gate.Config.LockTimeoutMillis = 3000
	gate.Config.StatementTimeoutMillis = 4000
	base, err := postgres.NewWorkerPool(baseCtx, "tickets", gate.Config)
	tickettest.Check(t, err)
	cfg := base.Config()
	base.Close()
	socket := make(chan net.Conn, 1)
	var publishing atomic.Bool
	cfg.ConnConfig.Tracer = queryHook(func(conn *pgx.Conn, sql string) {
		if strings.Contains(sql, "UPDATE app.export_runs") {
			publishing.Store(true)
		}
		if sql == "commit" && publishing.Swap(false) {
			gate.Hold()
			socket <- conn.PgConn().Conn()
		}
	})
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	spare, err := pool.Acquire(t.Context())
	tickettest.Check(t, err)
	err = pool.Ping(t.Context())
	spare.Release()
	tickettest.Check(t, err)
	done := l.async(t, worker.Exports(pool), job)
	t.Cleanup(gate.Release)
	gate.Wait(t)
	tickettest.Check(t, (<-socket).Close())
	gate.Release()
	err = <-done
	fresh := tickettest.Connect(t, l.cluster.AdminDSN("tickets"))
	var status string
	var expires *time.Time
	tickettest.Check(t, fresh.QueryRow(t.Context(), `SELECT status,expires_at FROM app.export_runs WHERE river_job_id=$1`, job.ID).Scan(&status, &expires))
	if rollback {
		l.assert(t, `SELECT state='running' FROM app.river_job WHERE id=$1`, job.ID)
		if !errors.Is(err, postgres.ErrCommitUnknown) || status != "pending" || expires != nil {
			t.Fatalf("rollback: %s, %v", status, err)
		}
		l.exec(t, `DROP TRIGGER abort_export ON app.export_runs; DROP FUNCTION app.abort_export()`)
	} else if err != nil || status != "succeeded" || expires == nil {
		t.Fatalf("committed: %s, %v", status, err)
	}
	if !rollback {
		l.success(t, job, tickettest.OpenCSV, 1)
	}
	l.exec(t, `UPDATE app.tickets SET title='after' WHERE tenant_id=$1 AND ticket_id=2`, tickettest.TenantID)
	tickettest.Check(t, worker.Exports(l.pool).Generate(rivertest.WorkContext(t.Context(), l.inserter), l.deliver(t, job)))
	if rollback {
		l.success(t, job, "ticket_id,status,title\n2,open,after\n", 2)
	} else {
		l.assert(t, `SELECT result_bytes=$3 AND expires_at=$2 FROM app.export_runs WHERE river_job_id=$1`, job.ID, expires, []byte(tickettest.OpenCSV))
	}
	l.exec(t, `UPDATE app.tickets SET title='Delivery' WHERE tenant_id=$1 AND ticket_id=2`, tickettest.TenantID)
}
