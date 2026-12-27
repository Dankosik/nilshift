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

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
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
	r.exec(t, `UPDATE app.attachment_upload SET state='verified',version_id='v1',size=expected_size,
 sha256=expected_sha256 WHERE upload_id=$1`, id)
}

func (r *replica) confirm(t *testing.T, id string) *http.Request {
	t.Helper()
	return r.request(t, "author", http.MethodPost, "/v1/uploads/"+id+"/confirm", "")
}

func TestConfirmation(t *testing.T) {
	s := newSite(t)
	gate := s.cluster.Gate(t, "attachments_app")
	s.config.Postgres = gate.Config
	s.config.Postgres.WriteLockTimeoutMillis = 1500
	r := s.start(t)
	t.Run("author and replay", r.authorConfirmation)
	t.Run("expiry", r.expiry)
	t.Run("deadline after wait", r.lateConfirmation)
	t.Run("replay during confirmation", r.replayDuringConfirmation)
	t.Run("commit", func(t *testing.T) { r.commitConfirmation(t, gate) })
}

func (r *replica) replayDuringConfirmation(t *testing.T) {
	ctx := t.Context()
	id := r.reserve(t)
	r.verifyUpload(t, id)
	observer := connect(t, r.cluster.AdminDSN("attachments"))
	r.exec(t, "UPDATE app.attachment_upload SET expires_at=clock_timestamp()+interval '1 second' WHERE upload_id=$1", id)
	tx := begin(t, r.admin)
	var onTime bool
	check(t, tx.QueryRow(ctx, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=clock_timestamp()
 WHERE upload_id=$1 RETURNING confirmed_at < expires_at`, id).Scan(&onTime))
	if !onTime {
		t.Fatal("confirmation missed the deadline")
	}
	pgtest.AwaitSQL(t, observer, 3*time.Second, 10*time.Millisecond,
		"SELECT state='verified' AND expires_at <= clock_timestamp() FROM app.attachment_upload WHERE upload_id=$1", id)
	waiting := r.pending(t, r.put(t, id, "abc"))
	awaitBlocked(t, observer, tx)
	check(t, tx.Commit(ctx))
	got := <-waiting
	check(t, got.Err)
	if got.Status != http.StatusNoContent || len(got.Body) != 0 {
		t.Fatalf("PUT after timely confirmation: %d %s", got.Status, got.Body)
	}
}

func (r *replica) authorConfirmation(t *testing.T) {
	id := r.reserve(t)
	path := "/v1/uploads/" + id + "/confirm"
	r.send(t, r.request(t, "", http.MethodPost, path, "{}"), 401, "unauthorized")
	req := r.confirm(t, id)
	req.Header.Set("Authorization", "Bearer "+r.issuer.SignAccess(t, map[string]any{"sub": "author", "scope": "attachments.access"}))
	r.send(t, req, 403, "forbidden")
	r.send(t, r.request(t, "author", http.MethodPost, path, "{}"), 400, "invalid_request")
	r.send(t, r.request(t, "author", http.MethodPost, path+"?version=other", ""), 400, "invalid_request")
	req = r.confirm(t, id)
	req.Header.Set("Idempotency-Key", `"extra"`)
	r.send(t, req, 400, "invalid_request")
	r.send(t, r.confirm(t, "bad"), 400, "invalid_request")
	r.send(t, r.confirm(t, uuid.New().String()), 404, "not_found")
	r.send(t, r.confirm(t, id), 409, "conflict")
	r.verifyUpload(t, id)
	first := r.send(t, r.confirm(t, id), 200, "")
	var result api.Attachment
	check(t, json.Unmarshal(first.Body, &result, json.RejectUnknownMembers(true)))
	if result.AttachmentID != id || result.AttachmentPath != "/v1/tickets/"+r.ticket+"/attachments/"+id+"/content" {
		t.Fatalf("unexpected confirmation: %s", first.Body)
	}
	confirmed := r.confirmedAt(t, id, "v1")
	r.ageUpload(t, id)
	again := r.send(t, r.confirm(t, id), 200, "")
	if string(again.Body) != string(first.Body) || !r.confirmedAt(t, id, "v1").Equal(confirmed) {
		t.Fatal("confirmation replay changed the original decision")
	}
	for _, subject := range []string{"staff", "other", "foreign"} {
		r.send(t, r.request(t, subject, http.MethodPost, path, ""), 404, "not_found")
	}
	open := r.reserve(t)
	observer := connect(t, r.cluster.AdminDSN("attachments"))
	tx := begin(t, r.admin)
	_, err := tx.Exec(t.Context(), `UPDATE app.ticket_member SET active=false
 WHERE tenant_id=$1 AND ticket_id=$2 AND role='author'`, r.tenant, r.ticket)
	check(t, err)
	waiting := r.pending(t, r.confirm(t, id))
	awaitBlocked(t, observer, tx)
	check(t, tx.Commit(t.Context()))
	expectProblem(t, <-waiting, 404, "not_found")
	r.send(t, r.confirm(t, open), 404, "not_found")
	r.exec(t, "UPDATE app.ticket_member SET active=true WHERE tenant_id=$1 AND ticket_id=$2", r.tenant, r.ticket)
}

func (r *replica) ageUpload(t *testing.T, id string) {
	t.Helper()
	r.exec(t, `UPDATE app.attachment_upload SET created_at=created_at-interval '1 day',
 expires_at=expires_at-interval '1 day' WHERE upload_id=$1`, id)
}

func (r *replica) confirmedAt(t *testing.T, id, version string) time.Time {
	t.Helper()
	var at time.Time
	check(t, r.admin.QueryRow(t.Context(), `SELECT confirmed_at FROM app.attachment_upload
 WHERE upload_id=$1 AND state='confirmed' AND version_id=$2`, id, version).Scan(&at))
	return at
}

func begin(t *testing.T, conn *pgx.Conn) pgx.Tx {
	t.Helper()
	tx, err := conn.Begin(t.Context())
	check(t, err)
	t.Cleanup(func() { _ = postgres.Rollback(t.Context(), tx) })
	return tx
}

func awaitBlocked(t *testing.T, observer *pgx.Conn, blocker pgx.Tx) {
	t.Helper()
	pgtest.AwaitSQL(t, observer, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS(SELECT FROM pg_stat_activity
 WHERE usename='attachments_app' AND $1::bigint=ANY(pg_blocking_pids(pid)))`, int64(blocker.Conn().PgConn().PID()))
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

func expireOne(t *testing.T, tx pgx.Tx, want int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	got, err := cleanup.Expire(ctx, tx, 1)
	check(t, err)
	if got.Expired != want {
		t.Fatalf("expired %d rows, want %d", got.Expired, want)
	}
}

func (r *replica) expiry(t *testing.T) {
	ctx := t.Context()
	worker := connect(t, r.cluster.DSN("attachments_worker"))
	observer := connect(t, r.cluster.AdminDSN("attachments"))
	verified := r.reserve(t)
	r.verifyUpload(t, verified)
	r.ageUpload(t, verified)
	r.send(t, r.confirm(t, verified), 410, "upload_expired")
	open := r.reserve(t)
	r.ageUpload(t, open)
	r.send(t, r.confirm(t, open), 410, "upload_expired")
	tx := begin(t, worker)
	expireOne(t, tx, 1)
	waiting := r.pending(t, r.confirm(t, verified))
	awaitBlocked(t, observer, tx)
	check(t, tx.Rollback(ctx))
	expectProblem(t, <-waiting, 410, "upload_expired")
	var ok bool
	check(t, observer.QueryRow(ctx, "SELECT state='verified' FROM app.attachment_upload WHERE upload_id=$1", verified).Scan(&ok))
	if !ok {
		t.Fatal("rolled back expiry became visible")
	}
	tx = begin(t, worker)
	expireOne(t, tx, 1)
	waiting = r.pending(t, r.confirm(t, verified))
	awaitBlocked(t, observer, tx)
	check(t, tx.Commit(ctx))
	expectProblem(t, <-waiting, 410, "upload_expired")
	r.send(t, r.confirm(t, verified), 410, "upload_expired")
	check(t, observer.QueryRow(ctx, `SELECT
 (SELECT state='expired' AND version_id='v1' FROM app.attachment_upload WHERE upload_id=$1)
 AND (SELECT state='open' FROM app.attachment_upload WHERE upload_id=$2)`, verified, open).Scan(&ok))
	if !ok {
		t.Fatal("expiry changed the wrong batch")
	}
	lock := begin(t, r.admin)
	_, err := lock.Exec(ctx, "SELECT FROM app.attachment_upload WHERE upload_id=$1 FOR UPDATE", open)
	check(t, err)
	tx = begin(t, worker)
	expireOne(t, tx, 0)
	check(t, lock.Rollback(ctx))
	expireOne(t, tx, 1)
	check(t, tx.Commit(ctx))
	check(t, observer.QueryRow(ctx, "SELECT state='expired' FROM app.attachment_upload WHERE upload_id=$1", open).Scan(&ok))
	if !ok {
		t.Fatal("skipped upload never expired")
	}
	r.send(t, r.confirm(t, open), 410, "upload_expired")
}

func (r *replica) lateConfirmation(t *testing.T) {
	ctx := t.Context()
	observer := connect(t, r.cluster.AdminDSN("attachments"))
	id := r.reserve(t)
	r.verifyUpload(t, id)
	tx := begin(t, r.admin)
	_, err := tx.Exec(ctx, "SELECT FROM app.attachment_upload WHERE upload_id=$1 FOR UPDATE", id)
	check(t, err)
	r.send(t, r.confirm(t, id), 504, "timeout")
	waiting := r.pending(t, r.confirm(t, id))
	awaitBlocked(t, observer, tx)
	_, err = tx.Exec(ctx, "UPDATE app.attachment_upload SET expires_at=clock_timestamp() WHERE upload_id=$1", id)
	check(t, err)
	check(t, tx.Commit(ctx))
	expectProblem(t, <-waiting, 410, "upload_expired")
	var verified bool
	check(t, observer.QueryRow(ctx, `SELECT state='verified' AND confirmed_at IS NULL
 FROM app.attachment_upload WHERE upload_id=$1`, id).Scan(&verified))
	if !verified {
		t.Fatal("late request published the upload")
	}
}

func (r *replica) commitConfirmation(t *testing.T, gate *postgrestest.Gate) {
	id := r.reserve(t)
	r.verifyUpload(t, id)
	at := r.interruptConfirmation(t, gate, id, "v1")
	r.ageUpload(t, id)
	again := r.send(t, r.confirm(t, id), 200, "")
	var result api.Attachment
	check(t, json.Unmarshal(again.Body, &result))
	if result.AttachmentID != id || !r.confirmedAt(t, id, "v1").Equal(at) {
		t.Fatal("retry changed the committed decision")
	}
}

func (r *replica) interruptConfirmation(t *testing.T, gate *postgrestest.Gate, id, version string) time.Time {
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
	at := r.confirmedAt(t, id, version)
	expectProblem(t, <-waiting, 500, "outcome_unknown")
	return at
}
