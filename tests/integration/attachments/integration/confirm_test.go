//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func (r *replica) reserve(t *testing.T) string {
	t.Helper()
	got := r.send(t, r.post(t, "author", r.ticket, uuid.New().String(), file), 201, "")
	var created api.Created
	check(t, json.Unmarshal(got.Body, &created))
	return created.UploadID
}

func (r *replica) verifyUpload(t *testing.T, id string) {
	t.Helper()
	r.exec(t, `UPDATE app.attachment_upload SET state='verified' WHERE upload_id=$1`, id)
}

func (r *replica) confirm(t *testing.T, id string) *http.Request {
	t.Helper()
	return r.request(t, "author", http.MethodPost, "/v1/uploads/"+id+"/confirm", "")
}

func (r *replica) ageUpload(t *testing.T, id string) {
	t.Helper()
	r.exec(t, `UPDATE app.attachment_upload SET created_at=created_at-interval '1 day',
 expires_at=expires_at-interval '1 day' WHERE upload_id=$1`, id)
}

func (r *replica) confirmedAt(t *testing.T, id string) time.Time {
	t.Helper()
	var at time.Time
	check(t, r.admin.QueryRow(t.Context(), `SELECT confirmed_at FROM app.attachment_upload
 WHERE upload_id=$1 AND state='confirmed'`, id).Scan(&at))
	return at
}

func begin(t *testing.T, conn *pgx.Conn) pgx.Tx {
	t.Helper()
	tx, err := conn.Begin(t.Context())
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = postgres.Rollback(ctx, tx)
	})
	return tx
}

func expectProblem(t *testing.T, got probe.HTTPResult, status int, code string) {
	t.Helper()
	check(t, got.Err)
	var p api.Problem
	check(t, json.Unmarshal(got.Body, &p, json.RejectUnknownMembers(true)))
	if got.Status != status || got.Media != "application/problem+json" || p.Code != code || int(p.Status) != status || p.Title == "" {
		t.Fatalf("want %d %s, got %d %s", status, code, got.Status, got.Body)
	}
}

func (r *replica) interruptConfirmation(t *testing.T, gate *postgrestest.Gate, id string) time.Time {
	t.Helper()
	ctx := t.Context()
	observer := connect(t, r.cluster.AdminDSN("attachments"))
	r.exec(t, `CREATE FUNCTION app.hold_confirmation() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
  IF NOT pg_try_advisory_xact_lock(71) THEN
   RAISE serialization_failure;
  END IF;
  PERFORM pg_advisory_xact_lock(72);
  RETURN NEW;
 END $$;
 CREATE CONSTRAINT TRIGGER hold_confirmation AFTER UPDATE ON app.attachment_upload
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.state='confirmed' AND OLD.state='verified')
 EXECUTE FUNCTION app.hold_confirmation()`)
	t.Cleanup(func() {
		r.cleanupExec(t, `DROP TRIGGER IF EXISTS hold_confirmation ON app.attachment_upload; DROP FUNCTION IF EXISTS app.hold_confirmation()`)
	})
	tx := begin(t, r.admin)
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(71)")
	check(t, err)
	r.send(t, r.confirm(t, id), 503, "dependency_unavailable")
	check(t, tx.Rollback(ctx))
	var verified bool
	check(t, observer.QueryRow(ctx, "SELECT state='verified' FROM app.attachment_upload WHERE upload_id=$1", id).Scan(&verified))
	if !verified {
		t.Fatal("aborted confirmation visible")
	}
	tx = begin(t, r.admin)
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(72)")
	check(t, err)
	waiting := r.pending(t, r.confirm(t, id))
	pgtest.AwaitSQL(t, observer, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS(SELECT FROM pg_stat_activity
 WHERE usename='attachments_app' AND lower(query)='commit' AND $1::bigint=ANY(pg_blocking_pids(pid)))`, int64(r.admin.PgConn().PID()))
	gate.Hold()
	defer gate.Release()
	check(t, tx.Commit(ctx))
	gate.Wait(t)
	at := r.confirmedAt(t, id)
	expectProblem(t, <-waiting, 500, "outcome_unknown")
	return at
}
