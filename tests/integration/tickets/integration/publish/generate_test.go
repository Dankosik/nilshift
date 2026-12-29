//go:build integration

package publish_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertest"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/export"
	"example.com/backend/tests/integration/tickets/worker"
)

type lab struct {
	cluster   *pgtest.Cluster
	admin     *pgx.Conn
	app, pool *pgxpool.Pool
	inserter  *river.Client[pgx.Tx]
}

func TestExportPublication(t *testing.T) {
	if raw := os.Getenv("TICKET_EXPORT_CHILD"); raw != "" {
		child(t, raw)
		return
	}
	c := tickettest.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	app, err := postgres.NewPool(ctx, "tickets", c.Config("tickets_app"))
	tickettest.Check(t, err)
	t.Cleanup(app.Close)
	pool, err := postgres.NewWorkerPool(ctx, "tickets", c.Config("tickets_worker"))
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	client, err := enqueue.NewInserter()
	tickettest.Check(t, err)
	l := &lab{cluster: c, admin: tickettest.Connect(t, c.AdminDSN("tickets")), app: app, pool: pool, inserter: client}
	t.Run("crash_before_publication", l.crash)
	t.Run("late_return", l.lateReturn)
	t.Run("filtered_snapshot", l.filtered)
	t.Run("incorrect_delivery", l.wrongJob)
	t.Run("stale_failure", l.staleFailure)
	t.Run("after_winner", l.afterWinner)
	t.Run("stale_first_claim", l.staleClaim)
	t.Run("denied_at_read", l.denied)
	t.Run("revoked_after_read", l.revoke)
	t.Run("snapshot_changes", l.snapshot)
	t.Run("consistent_reads", l.consistentReads)
	t.Run("lost_commit", func(t *testing.T) { l.lostReply(t, false) })
	t.Run("lost_rollback", func(t *testing.T) { l.lostReply(t, true) })
	t.Run("csv_limits", l.limits)
}

func (l *lab) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := l.admin.Exec(t.Context(), sql, args...)
	tickettest.Check(t, err)
}

func (l *lab) assert(t *testing.T, sql string, args ...any) {
	t.Helper()
	var ok bool
	tickettest.Check(t, l.admin.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", sql)
	}
}

func (l *lab) enqueue(t *testing.T, status string) *river.Job[exportjob.GenerateArgs] {
	t.Helper()
	ctx := t.Context()
	args := exportjob.GenerateArgs{ExportID: uuid.NewV7().String()}
	job := &river.Job[exportjob.GenerateArgs]{Args: args}
	tickettest.Check(t, postgres.Transact(ctx, l.app, func(tx pgx.Tx) error {
		res, err := l.inserter.InsertTx(ctx, tx, args, &river.InsertOpts{Queue: export.Queue})
		if err != nil {
			return err
		}
		job.JobRow = res.Job
		_, err = tx.Exec(ctx, `INSERT INTO app.export_runs
			(export_id,tenant_id,user_id,intent_version,input,river_job_id)
			VALUES ($1,$2,$3,2,jsonb_build_object('filter',jsonb_build_object('format','csv','filters',jsonb_build_object('status',$4::text)),
				'request',jsonb_build_object('operation','tickets.export.start','key',gen_random_uuid()),'lifetime_us',86400000000),$5)`, args.ExportID, tickettest.TenantID, tickettest.UserID, status, job.ID)
		return err
	}))
	return job
}

func (l *lab) deliver(t *testing.T, job *river.Job[exportjob.GenerateArgs]) *river.Job[exportjob.GenerateArgs] {
	t.Helper()
	ctx := t.Context()
	copyJob := &river.Job[exportjob.GenerateArgs]{Args: job.Args}
	tickettest.Check(t, postgres.Transact(ctx, l.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.river_job SET state='running',finalized_at=NULL,attempt=attempt+1,
			attempted_at=clock_timestamp(),attempted_by=array_append(attempted_by,'test') WHERE id=$1`, job.ID)
		if err != nil {
			return err
		}
		copyJob.JobRow, err = l.inserter.JobGetTx(ctx, tx, job.ID)
		return err
	}))
	return copyJob
}

func (l *lab) success(t *testing.T, job *river.Job[exportjob.GenerateArgs], want string, attempt int) {
	t.Helper()
	l.assert(t, `SELECT status='succeeded' AND result_bytes=$2 AND size_bytes=$3
		AND EXISTS (SELECT FROM app.river_job WHERE id=$1 AND attempt=$4 AND state='completed') AND failure_code IS NULL
		AND created_at <= snapshot_at AND snapshot_at <= finalized_at
		AND expires_at-finalized_at=interval '24 hours'
		FROM app.export_runs WHERE river_job_id=$1`, job.ID, []byte(want), len(want), attempt)
}

func (l *lab) filtered(t *testing.T) {
	for _, tc := range []struct{ status, want string }{
		{"closed", tickettest.ClosedCSV}, {"open", tickettest.OpenCSV},
	} {
		job := l.deliver(t, l.enqueue(t, tc.status))
		tickettest.Check(t, worker.Exports(l.pool).Generate(rivertest.WorkContext(t.Context(), l.inserter), job))
		l.success(t, job, tc.want, 1)
	}
}

func (l *lab) limits(t *testing.T) {
	l.exec(t, `DELETE FROM app.tickets WHERE tenant_id=$1`, tickettest.TenantID)
	w := worker.Exports(l.pool)
	job := l.deliver(t, l.enqueue(t, "closed"))
	tickettest.Check(t, w.Generate(rivertest.WorkContext(t.Context(), l.inserter), job))
	l.success(t, job, "ticket_id,status,title\n", 1)
	var want strings.Builder
	want.WriteString("ticket_id,status,title\n")
	for i := 1; i <= 255; i++ {
		fmt.Fprintf(&want, "%d,closed,%s\n", i, strings.Repeat("я", 2048))
	}
	want.WriteString("256,closed,")
	last := 1048576 - want.Len() - 1
	want.WriteString(strings.Repeat("x", last))
	want.WriteString("\n")
	l.exec(t, `INSERT INTO app.tickets(tenant_id,ticket_id,status,title)
		SELECT $1,i,'closed',CASE WHEN i=256 THEN repeat('x',$2) ELSE repeat('я',2048) END
		FROM generate_series(1,256) i`, tickettest.TenantID, last)
	job = l.deliver(t, l.enqueue(t, "closed"))
	start := time.Now()
	tickettest.Check(t, w.Generate(rivertest.WorkContext(t.Context(), l.inserter), job))
	t.Logf("1 MiB publication in %s", time.Since(start))
	l.success(t, job, want.String(), 1)
	l.exec(t, `UPDATE app.tickets SET title=title||'x' WHERE tenant_id=$1 AND ticket_id=256`, tickettest.TenantID)
	job = l.deliver(t, l.enqueue(t, "closed"))
	tickettest.Check(t, w.Generate(rivertest.WorkContext(t.Context(), l.inserter), job))
	l.assert(t, `SELECT status='failed' AND failure_code='result_too_large' AND result_bytes IS NULL
		FROM app.export_runs WHERE river_job_id=$1`, job.ID)
}
