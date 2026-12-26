//go:build integration

package jobs_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/tests/fixtures/pgtest"
)

func assertDiagnostic(t *testing.T, db *pgx.Conn, sql string) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql).Scan(&ok))
	if !ok {
		t.Fatalf("unexpected diagnostics for %s", sql)
	}
}

func TestRiverHistoryDiagnostics(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, ordersRoot, "orders", "app,worker")
	db := adminConn(t, c)
	reader := pgtest.DiagnosticReader(t, db, "river_backlog.sql")
	ctx := t.Context()
	_, err := db.Exec(ctx, `INSERT INTO app.river_job(kind, queue, args, max_attempts, state, finalized_at)
		VALUES ('test', 'first', '{"token":"private_job_canary"}', 1, 'completed', now()-interval '2 hours'),
			('test', 'first', '{}', 1, 'completed', now()-interval '30 minutes'),
			('test', 'second', '{}', 1, 'completed', now()-interval '1 minute'),
			('other', 'first', '{}', 1, 'completed', now()-interval '3 hours'),
			('test', 'first', '{}', 1, 'available', NULL)`)
	check(t, err)
	assertDiagnostic(t, reader, "SELECT count(*)=1 AND max(job_count)=1 FROM diagnostics.river_backlog")
	assertDiagnostic(t, reader, "SELECT mode='unknown' AND leader_id IS NULL FROM diagnostics.river_maintenance")
	assertDiagnostic(t, reader, `SELECT count(*)=3 AND count(eligible_count)=0 AND count(held_count)=0
		AND count(not_due_count)=0 AND count(oldest_eligible_seconds)=0
		AND NOT bool_or(to_jsonb(h)::text LIKE '%private_job_canary%') FROM diagnostics.river_completed h`)
	for _, q := range []string{"SELECT args FROM app.river_job", "DELETE FROM app.river_job", "DELETE FROM diagnostics.river_jobs"} {
		_, err := reader.Exec(ctx, q)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("expected insufficient privilege for %s, got %v", q, err)
		}
	}
	_, err = reader.Exec(ctx, "BEGIN READ ONLY; SET LOCAL app.river_candidate_retention_ns = '{-1,-1}'")
	check(t, err)
	assertDiagnostic(t, reader, `SELECT mode='hold' AND held_count=2 AND eligible_count=0 AND not_due_count=0
		AND oldest_eligible_seconds IS NULL AND oldest_completed_seconds BETWEEN 7200 AND 7260
		FROM diagnostics.river_completed WHERE queue='first' AND kind='test'`)
	_, err = reader.Exec(ctx, "SET LOCAL app.river_candidate_retention_ns = '{-1,3600000000000}'")
	check(t, err)
	assertDiagnostic(t, reader, `SELECT mode='conflict' AND stop_cleanup FROM diagnostics.river_maintenance`)
	assertDiagnostic(t, reader, "SELECT count(held_count)=0 AND count(eligible_count)=0 FROM diagnostics.river_completed")
	_, err = reader.Exec(ctx, "SET LOCAL app.river_candidate_retention_ns = '{3600000000000,NULL}'")
	check(t, err)
	assertDiagnostic(t, reader, `SELECT mode='unknown' AND stop_cleanup FROM diagnostics.river_maintenance`)
	assertDiagnostic(t, reader, "SELECT count(eligible_count)=0 FROM diagnostics.river_completed")
	_, err = reader.Exec(ctx, "SET LOCAL app.river_candidate_retention_ns = '{3600000000000,3600000000000}'")
	check(t, err)
	assertDiagnostic(t, reader, `SELECT mode='cleanup' AND held_count=0 AND eligible_count=1 AND not_due_count=1
		AND oldest_eligible_seconds BETWEEN 3600 AND 3660 FROM diagnostics.river_completed WHERE queue='first' AND kind='test'`)
	assertDiagnostic(t, reader, `SELECT eligible_count=0 AND oldest_eligible_seconds IS NULL
		FROM diagnostics.river_completed WHERE queue='second'`)
	_, err = reader.Exec(ctx, "SET LOCAL app.river_candidate_retention_ns = '{0}'")
	check(t, err)
	assertDiagnostic(t, reader, `SELECT mode='unknown' AND stop_cleanup FROM diagnostics.river_maintenance`)
	_, err = reader.Exec(ctx, "COMMIT")
	check(t, err)
	assertDiagnostic(t, reader, `SELECT mode='unknown' FROM diagnostics.river_maintenance`)
}
