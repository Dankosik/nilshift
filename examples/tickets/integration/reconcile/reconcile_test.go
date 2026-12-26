//go:build integration

package reconcile_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
)

type lab struct {
	cluster *pgtest.Cluster
	db      *pgx.Conn
	pool    *pgxpool.Pool
}

func (l *lab) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := l.db.Exec(t.Context(), query, args...)
	tickettest.Check(t, err)
}

func assert(t *testing.T, db *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	tickettest.Check(t, db.QueryRow(t.Context(), query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", query)
	}
}

func TestTicketReconciliation(t *testing.T) {
	c := tickettest.Start(t)
	db := tickettest.Connect(t, c.AdminDSN("tickets"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "tickets", c.Config("tickets_worker"))
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	l := &lab{cluster: c, db: db, pool: pool}
	t.Run("job_identity_and_continuation", l.continuation)
	t.Run("progress_past_locks_and_retries", l.progress)
	t.Run("cleanup", l.cleanup)
}

func (l *lab) cleanup(t *testing.T) {
	l.seed(t, 2)
	l.exec(t, `INSERT INTO app.request_receipt
		(tenant_id,principal_id,operation,idempotency_key,comparison_version,intent,response_version,http_status,response)
		SELECT tenant_id,user_id,'start',gen_random_uuid(),1,'{}',1,202,jsonb_build_object('export_id',export_id)
		FROM app.ticket_exports`)
	first := tickettest.StartWorker(t, l.cluster.Config("tickets_worker"))
	pgtest.AwaitSQLWhileRunning(t, l.db, first, 30*time.Second, 20*time.Millisecond, `SELECT count(*)=2
		FROM app.ticket_exports e JOIN app.river_job j ON j.id=e.river_job_id
		WHERE e.status='succeeded' AND j.state='completed' AND e.result_bytes=$1
		AND EXISTS (SELECT FROM app.river_job WHERE kind='tickets_reconcile_exports' AND state='completed')`, []byte(tickettest.ClosedCSV))
	tickettest.Check(t, first.Stop())
	l.scan(t)
	assert(t, l.db, `SELECT count(*)=2 FROM app.ticket_exports WHERE result_bytes IS NOT NULL`)
	var id string
	tickettest.Check(t, l.db.QueryRow(t.Context(), `SELECT export_id FROM app.ticket_exports WHERE river_job_id=1`).Scan(&id))
	tickettest.Expire(t, l.db, id)
	l.exec(t, `CREATE TEMP TABLE expired AS SELECT * FROM app.ticket_exports WHERE river_job_id=1`)
	l.scan(t)
	l.scan(t)
	assert(t, l.db, `SELECT count(*)=2 AND bool_and(e.status='succeeded' AND e.size_bytes=$1)
		AND bool_and(CASE WHEN river_job_id=1 THEN e.result_bytes IS NULL AND e.cleaned_at IS NOT NULL
			ELSE e.result_bytes=$2 END)
		FROM app.ticket_exports e JOIN app.request_receipt r ON r.response->>'export_id'=e.export_id::text`,
		len(tickettest.ClosedCSV), []byte(tickettest.ClosedCSV))
	assert(t, l.db, `SELECT (to_jsonb(e)-'result_bytes'-'cleaned_at')=(to_jsonb(x)-'result_bytes'-'cleaned_at')
		FROM app.ticket_exports e JOIN expired x USING(export_id)`)
}

func (l *lab) progress(t *testing.T) {
	const n = worker.BatchSize
	l.seed(t, 3*n+1)
	l.exec(t, `UPDATE app.river_job SET state='retryable',attempt=1,scheduled_at=now()+interval '1 hour' WHERE id<=$1`, n)
	l.exec(t, `UPDATE app.river_job SET state='completed',finalized_at=now() WHERE id>$1`, n)
	l.exec(t, `UPDATE app.ticket_exports SET generation=2,lease_until=now()+interval '1 hour' WHERE river_job_id<=$1 AND river_job_id%2=0`, n)
	l.exec(t, `UPDATE app.river_job SET state='completed',finalized_at=now() WHERE id<=$1 AND id%2=0`, n)
	tx, err := l.db.Begin(t.Context())
	tickettest.Check(t, err)
	defer func() { _ = postgres.Rollback(t.Context(), tx) }()
	_, err = tx.Exec(t.Context(), `SELECT FROM app.ticket_exports WHERE river_job_id=$1 FOR UPDATE`, n+2)
	tickettest.Check(t, err)
	_, err = tx.Exec(t.Context(), `SELECT FROM app.river_job WHERE id BETWEEN $1 AND $2 FOR UPDATE`, n+3, 2*n+2)
	tickettest.Check(t, err)
	l.scan(t)
	assert(t, l.db, `SELECT count(*) FILTER(WHERE status='failed')=$1
		AND bool_and(status='failed' AND failure_code='execution_lost') FILTER(WHERE river_job_id=$1+1 OR river_job_id>2*$1+2)
		AND bool_and(status='pending') FILTER(WHERE river_job_id<=$1 OR river_job_id BETWEEN $1+2 AND 2*$1+2)
		FROM app.ticket_exports`, n)
	tickettest.Check(t, tx.Commit(t.Context()))
	l.scan(t)
	assert(t, l.db, `SELECT count(*) FILTER(WHERE status='failed')=2*$1
		AND bool_and(status='pending' AND (river_job_id%2=1 OR (lease_until>now() AND generation=2))) FILTER(WHERE river_job_id<=$1)
		FROM app.ticket_exports`, n)
	l.scan(t)
	assert(t, l.db, `SELECT count(*) FILTER(WHERE status='failed')=2*$1+1
		AND bool_and(status='pending') FILTER(WHERE river_job_id<=$1) FROM app.ticket_exports`, n)
}

func (l *lab) seed(t *testing.T, count int) {
	t.Helper()
	l.exec(t, `TRUNCATE app.ticket_exports, app.request_receipt, app.river_job RESTART IDENTITY`)
	l.exec(t, `WITH jobs AS (
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
		SELECT 'tickets_generate_export','ticket_exports',jsonb_build_object('export_id',gen_random_uuid()),3
		FROM generate_series(1,$1::integer) RETURNING id,args
	)
	INSERT INTO app.ticket_exports
		(export_id,tenant_id,user_id,intent_version,format,filter_status,river_job_id,created_at)
	SELECT (args->>'export_id')::uuid,$2,$3,1,'csv','closed',id,now()-interval '1 day'+id*interval '1 second'
	FROM jobs`, count, tickettest.TenantID, tickettest.UserID)
}

func (l *lab) scan(t *testing.T) {
	t.Helper()
	tickettest.Check(t, (&worker.Reconcile{Pool: l.pool}).Work(t.Context(), nil))
}

func (l *lab) continuation(t *testing.T) {
	l.seed(t, 13)
	l.exec(t, `DELETE FROM app.river_job WHERE id=1;
		UPDATE app.river_job SET queue='another_queue' WHERE id=2;
		UPDATE app.river_job SET kind='tickets_reconcile_exports' WHERE id=3;
		UPDATE app.river_job SET args=(SELECT args FROM app.river_job WHERE id=5) WHERE id=4;
		UPDATE app.river_job SET state='completed', finalized_at=now() WHERE id=6;
		UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE id=7;
		UPDATE app.river_job SET state='discarded', attempt=max_attempts, finalized_at=now() WHERE id IN (8,9);
		UPDATE app.river_job SET args='{}' WHERE id=9;
		UPDATE app.river_job SET state='pending' WHERE id=10;
		UPDATE app.river_job SET state='running', attempt=max_attempts, attempted_at=now()-interval '2 hours' WHERE id=11;
		UPDATE app.river_job SET state='scheduled', scheduled_at=now()+interval '1 hour' WHERE id=12;
		UPDATE app.river_job SET state='retryable', scheduled_at=now()+interval '1 hour', attempt=1 WHERE id=13;`)
	l.scan(t)
	assert(t, l.db, `SELECT array_agg(river_job_id ORDER BY river_job_id) FILTER (WHERE status='pending') = '{5,11,12,13}'
		AND array_agg(river_job_id) FILTER (WHERE failure_code='attempts_exhausted') = '{8}'
		AND array_agg(river_job_id ORDER BY river_job_id) FILTER (WHERE failure_code='execution_lost') = '{1,2,3,4,6,7,9,10}'
		FROM app.ticket_exports`)
}
