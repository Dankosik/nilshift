//go:build integration

package publish_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/examples/tickets/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
)

func async(t *testing.T, pool *pgxpool.Pool, job *river.Job[export.GenerateArgs]) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	wg.Go(func() { done <- worker.Exports(pool).Generate(ctx, job) })
	t.Cleanup(func() { cancel(); wg.Wait() })
	return done
}

func (l *lab) hold(t *testing.T, job *river.Job[export.GenerateArgs]) func() <-chan error {
	t.Helper()
	pool, ready, release := l.publicationBarrier(t)
	done := async(t, pool, job)
	select {
	case <-ready:
		return func() <-chan error { release(); return done }
	case err := <-done:
		t.Fatalf("no publication: %v", err)
	}
	return nil
}

func (l *lab) access(t *testing.T, allowed bool) {
	t.Helper()
	l.exec(t, `UPDATE app.ticket_members SET can_export=$3 WHERE tenant_id=$1 AND user_id=$2`,
		tickettest.TenantID, tickettest.UserID, allowed)
}

func (l *lab) wrongJob(t *testing.T) {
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
		tickettest.Check(t, w.Generate(t.Context(), job))
		l.assert(t, `SELECT generation=0 AND status='pending' FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
	}
}

func (l *lab) denied(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "closed"))
	l.exec(t, `UPDATE app.ticket_members SET active=false WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.UserID)
	release := l.hold(t, job)
	l.exec(t, `UPDATE app.ticket_members SET active=true WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.UserID)
	tickettest.Check(t, <-release())
	l.assert(t, `SELECT status='failed' AND failure_code='access_revoked' AND result_bytes IS NULL
		FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
}

func (l *lab) afterWinner(t *testing.T) {
	a := l.deliver(t, l.enqueue(t, "open"))
	release := l.hold(t, a)
	b := l.deliver(t, a)
	tickettest.Check(t, worker.Exports(l.pool).Generate(t.Context(), b))
	l.access(t, false)
	tickettest.Check(t, <-release())
	l.success(t, b, tickettest.OpenCSV, 2)
	l.access(t, true)
}

func (l *lab) staleFailure(t *testing.T) {
	a := l.deliver(t, l.enqueue(t, "closed"))
	l.access(t, false)
	releaseA := l.hold(t, a)
	l.access(t, true)
	b := l.deliver(t, a)
	releaseB := l.hold(t, b)
	tickettest.Check(t, <-releaseA())
	l.assert(t, `SELECT status='pending' AND generation=2 AND failure_code IS NULL FROM app.ticket_exports WHERE river_job_id=$1`, a.ID)
	tickettest.Check(t, <-releaseB())
	l.success(t, b, tickettest.ClosedCSV, 2)
}

func (l *lab) staleClaim(t *testing.T) {
	a := l.deliver(t, l.enqueue(t, "open"))
	l.exec(t, `UPDATE app.river_job SET attempt=0,attempted_by=NULL WHERE id=$1`, a.ID)
	b := l.deliver(t, a)
	releaseB := l.hold(t, b)
	w := worker.Exports(l.pool)
	tickettest.Check(t, w.Generate(t.Context(), a))
	l.assert(t, `SELECT status='pending' AND generation=1 AND result_bytes IS NULL FROM app.ticket_exports WHERE river_job_id=$1`, a.ID)
	tickettest.Check(t, <-releaseB())
	l.success(t, b, tickettest.OpenCSV, 1)
}

func (l *lab) revoke(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "open"))
	release := l.hold(t, job)
	l.access(t, false)
	l.assert(t, `SELECT lease_until>clock_timestamp() FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
	tickettest.Check(t, <-release())
	l.assert(t, `SELECT status='failed' AND failure_code='access_revoked' AND result_bytes IS NULL
		FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
	l.access(t, true)
}

func (l *lab) expire(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "open"))
	release := l.hold(t, job)
	locker := tickettest.Connect(t, l.cluster.AdminDSN("tickets"))
	_, err := locker.Exec(t.Context(), `BEGIN; SELECT 1 FROM app.ticket_members FOR UPDATE`)
	tickettest.Check(t, err)
	l.exec(t, `UPDATE app.ticket_exports SET lease_until=clock_timestamp()+interval '750 milliseconds' WHERE river_job_id=$1`, job.ID)
	done := release()
	pgtest.AwaitSQL(t, l.admin, 3*time.Second, 10*time.Millisecond,
		`SELECT lease_until>clock_timestamp() AND EXISTS(SELECT FROM pg_stat_activity WHERE usename='tickets_worker'
			AND $1=ANY(pg_blocking_pids(pid))) FROM app.ticket_exports WHERE river_job_id=$2`, locker.PgConn().PID(), job.ID)
	pgtest.AwaitSQL(t, l.admin, 3*time.Second, 10*time.Millisecond,
		`SELECT lease_until<=clock_timestamp() FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
	_, err = locker.Exec(t.Context(), "ROLLBACK")
	tickettest.Check(t, err)
	if err := <-done; err == nil || err.Error() != "lease_expired" {
		t.Fatalf("expected expired lease after lock: %v", err)
	}
	l.assert(t, `SELECT status='pending' AND generation=1 AND result_bytes IS NULL AND failure_code IS NULL
		FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
}

func (l *lab) snapshot(t *testing.T) {
	job := l.deliver(t, l.enqueue(t, "closed"))
	l.exec(t, `ALTER TABLE app.tickets RENAME TO originals;
		CREATE VIEW app.tickets AS SELECT tenant_id,ticket_id,status,
			CASE WHEN ticket_id=3 THEN (SELECT title FROM pg_advisory_xact_lock(902)) ELSE title END AS title
			FROM app.originals;
		GRANT SELECT ON app.tickets TO tickets_worker;
		SELECT pg_advisory_lock(902)`)
	done := async(t, l.traced(t, func(*pgx.Conn, string) {}), job)
	pgtest.AwaitSQL(t, l.admin, 5*time.Second, 10*time.Millisecond,
		`SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename='tickets_worker' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	l.assert(t, `SELECT generation=1 FROM app.ticket_exports WHERE river_job_id=$1 FOR UPDATE NOWAIT`, job.ID)
	var changed time.Time
	tickettest.Check(t, l.admin.QueryRow(t.Context(), `UPDATE app.originals SET title='new version'
		WHERE tenant_id=$1 AND ticket_id=3 RETURNING clock_timestamp()`, tickettest.TenantID).Scan(&changed))
	l.exec(t, "SELECT pg_advisory_unlock(902)")
	tickettest.Check(t, <-done)
	l.success(t, job, tickettest.ClosedCSV, 1)
	l.assert(t, `SELECT snapshot_at<=$2 FROM app.ticket_exports WHERE river_job_id=$1`, job.ID, changed)
	l.exec(t, `DROP VIEW app.tickets; ALTER TABLE app.originals RENAME TO tickets`)
	l.exec(t, `UPDATE app.tickets SET title=$2 WHERE tenant_id=$1 AND ticket_id=3`, tickettest.TenantID, "A \"quoted\"\nline")
}

func (l *lab) lostReply(t *testing.T, loseCommit int, rollback bool) {
	logs := diagnostics(t)
	job := l.deliver(t, l.enqueue(t, "open"))
	if rollback {
		l.exec(t, `CREATE FUNCTION app.abort_export() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'abort export'; END $$;
			CREATE CONSTRAINT TRIGGER abort_export AFTER UPDATE ON app.ticket_exports DEFERRABLE INITIALLY DEFERRED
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
	commits := 0
	var read bool
	cfg.ConnConfig.Tracer = queryHook(func(conn *pgx.Conn, sql string) {
		if strings.Contains(sql, "app.tickets") {
			read = true
		}
		if sql == "commit" {
			commits++
			if commits == loseCommit {
				gate.Hold()
				socket <- conn.PgConn().Conn()
			}
		}
	})
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	done := async(t, pool, job)
	t.Cleanup(gate.Release)
	gate.Wait(t)
	locker := tickettest.Connect(t, l.cluster.AdminDSN("tickets"))
	_, err = locker.Exec(t.Context(), "BEGIN")
	tickettest.Check(t, err)
	_, err = locker.Exec(t.Context(), `SELECT 1 FROM app.ticket_exports WHERE river_job_id=$1 FOR UPDATE`, job.ID)
	tickettest.Check(t, err)
	tickettest.Check(t, (<-socket).Close())
	gate.Release()
	pgtest.AwaitSQL(t, l.admin, 3*time.Second, 10*time.Millisecond,
		`SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename='tickets_worker'
			AND $1=ANY(pg_blocking_pids(pid)))`, locker.PgConn().PID())
	_, err = locker.Exec(t.Context(), "ROLLBACK")
	tickettest.Check(t, err)
	err = <-done
	phase := "publish"
	if loseCommit == 1 {
		phase = "claim"
	}
	log := logs.String()
	if strings.Count(log, `msg="export commit unconfirmed"`) != 1 ||
		!strings.Contains(log, `msg="export commit unconfirmed" reason=job_commit_unknown phase=`+phase+" ") ||
		strings.Contains(log, "Delivery") || strings.Contains(log, job.Args.ExportID) {
		t.Fatalf("expected one redacted diagnostic for unconfirmed %s", phase)
	}
	fresh := tickettest.Connect(t, l.cluster.AdminDSN("tickets"))
	var status string
	var expires *time.Time
	tickettest.Check(t, fresh.QueryRow(t.Context(), `SELECT status,expires_at FROM app.ticket_exports WHERE river_job_id=$1`, job.ID).Scan(&status, &expires))
	if loseCommit == 1 {
		if read || !errors.Is(err, postgres.ErrCommitUnknown) {
			t.Fatalf("snapshot after uncertain claim: read=%t err=%v", read, err)
		}
		l.assert(t, `SELECT generation=1 AND status='pending' AND result_bytes IS NULL FROM app.ticket_exports WHERE river_job_id=$1`, job.ID)
		tickettest.Check(t, worker.Exports(l.pool).Generate(t.Context(), l.deliver(t, job)))
		l.success(t, job, tickettest.OpenCSV, 2)
		return
	}
	if rollback {
		if !errors.Is(err, postgres.ErrCommitUnknown) || status != "pending" || expires != nil {
			t.Fatalf("rollback: %s, %v", status, err)
		}
		l.exec(t, `DROP TRIGGER abort_export ON app.ticket_exports; DROP FUNCTION app.abort_export()`)
	} else if err != nil || status != "succeeded" || expires == nil {
		t.Fatalf("committed: %s, %v", status, err)
	}
	l.exec(t, `UPDATE app.tickets SET title='after' WHERE tenant_id=$1 AND ticket_id=2`, tickettest.TenantID)
	tickettest.Check(t, worker.Exports(l.pool).Generate(t.Context(), l.deliver(t, job)))
	if rollback {
		l.success(t, job, "ticket_id,status,title\n2,open,after\n", 2)
	} else {
		l.success(t, job, tickettest.OpenCSV, 1)
		l.assert(t, `SELECT expires_at=$2 FROM app.ticket_exports WHERE river_job_id=$1`, job.ID, expires)
	}
	l.exec(t, `UPDATE app.tickets SET title='Delivery' WHERE tenant_id=$1 AND ticket_id=2`, tickettest.TenantID)
}
