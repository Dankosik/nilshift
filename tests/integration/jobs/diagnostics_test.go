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
	assertDiagnostic(t, reader, "SELECT NOT leader_present FROM diagnostics.river_leader")
	assertDiagnostic(t, reader, `SELECT count(*)=3 AND sum(completed_count)=4
		AND NOT bool_or(to_jsonb(h)::text LIKE '%private_job_canary%') FROM diagnostics.river_completed h`)
	assertDiagnostic(t, reader, `SELECT completed_count=2 AND oldest_completed_seconds BETWEEN 7200 AND 7260
		FROM diagnostics.river_completed WHERE queue='first' AND kind='test'`)
	for _, q := range []string{"SELECT args FROM app.river_job", "DELETE FROM app.river_job", "DELETE FROM diagnostics.river_jobs"} {
		_, err := reader.Exec(ctx, q)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("expected insufficient privilege for %s, got %v", q, err)
		}
	}
}
