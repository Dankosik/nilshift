//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func testAttachmentRestore(t *testing.T, db database, bucket *seaweed.Server) {
	t.Run("cleanup_bindings", func(t *testing.T) { testCleanupBindings(t, db) })
	db = database{db.cluster, connect(t, db.cluster.AdminDSN("attachments"))}
	db.reset(t)
	s := newSite(t, db)
	proxy := s.storage(t, bucket, nil)
	operator := database{s.cluster, connect(t, s.cluster.AdminDSN("postgres"))}
	r := s.start(t)
	abandoned := s.restoreBinding(t, r.upload(t), "verified")
	id := r.upload(t)
	accepted := s.restoreBinding(t, id, "verified")
	check(t, r.Stop())
	check(t, s.admin.Close(t.Context()))
	operator.exec(t, "CREATE DATABASE verified_copy TEMPLATE attachments ALLOW_CONNECTIONS false")

	s.admin = connect(t, s.cluster.AdminDSN("attachments"))
	var confirmedAt time.Time
	r = s.start(t)
	first := r.send(t, r.confirm(t, id), 200, "")
	var result api.Attachment
	check(t, json.Unmarshal(first.Body, &result, json.RejectUnknownMembers(true)))
	if result.AttachmentID != id || result.AttachmentPath != "/v1/tickets/"+s.ticket+"/attachments/"+id+"/content" {
		t.Fatal("confirmation identified another attachment")
	}
	check(t, r.Stop())
	check(t, s.admin.QueryRow(t.Context(), `SELECT confirmed_at
 FROM app.attachment_upload WHERE upload_id=$1 AND state='confirmed' AND object_key=$2`, id, accepted.key).Scan(&confirmedAt))
	check(t, s.admin.Close(t.Context()))
	operator.exec(t, "ALTER ROLE attachments_worker NOLOGIN")
	operator.exec(t, "ALTER DATABASE attachments ALLOW_CONNECTIONS false")
	operator.exec(t, "ALTER DATABASE attachments RENAME TO confirmed_copy")
	operator.exec(t, "CREATE DATABASE attachments TEMPLATE verified_copy ALLOW_CONNECTIONS false")
	s.openRestoredDatabase(t, operator)
	s.config.AcceptUploads = new(false)
	s.exec(t, "UPDATE app.attachment_upload SET created_at=created_at-interval '1 day', expires_at=expires_at-interval '1 day'")
	fence := begin(t, s.admin)
	_, err := fence.Exec(t.Context(), "LOCK TABLE app.attachment_upload IN SHARE MODE NOWAIT")
	check(t, err)
	requests := proxy.Requests.Load()
	r = s.start(t)
	r.send(t, r.post(t, "author", s.ticket, uuid.New().String(), file), 503, "unavailable")
	r.send(t, r.request(t, "staff", http.MethodGet, result.AttachmentPath, ""), 404, "not_found")
	check(t, r.Stop())
	check(t, fence.Rollback(t.Context()))
	s.count(t, 2)
	if s.restoreBinding(t, id, "verified") != accepted || proxy.Requests.Load() != requests {
		t.Fatal("isolated inspection changed the verified decision or contacted storage")
	}
	accepted.expect(t, bucket, true)
	abandoned.expect(t, bucket, true)
	check(t, s.admin.Close(t.Context()))
	operator.exec(t, "ALTER DATABASE attachments ALLOW_CONNECTIONS false")
	operator.exec(t, "ALTER DATABASE attachments RENAME TO isolated_copy")
	operator.exec(t, "CREATE DATABASE attachments TEMPLATE confirmed_copy ALLOW_CONNECTIONS false")
	s.openRestoredDatabase(t, operator)
	s.exec(t, "UPDATE app.attachment_upload SET created_at=created_at-interval '1 day', expires_at=expires_at-interval '1 day'")
	if s.restoreBinding(t, id, "confirmed") != accepted {
		t.Fatal("later backup lost the original binding")
	}
	accepted.expect(t, bucket, true)
	r = s.start(t)
	replay := r.send(t, r.confirm(t, id), 200, "")
	var unchanged bool
	check(t, s.admin.QueryRow(t.Context(), `SELECT confirmed_at=$2 AND expires_at <= clock_timestamp()
 FROM app.attachment_upload WHERE upload_id=$1`, id, confirmedAt).Scan(&unchanged))
	if !unchanged || !bytes.Equal(first.Body, replay.Body) {
		t.Fatal("replay changed the original confirmation")
	}
	r.send(t, r.request(t, "foreign", http.MethodGet, result.AttachmentPath, ""), 404, "not_found")
	r.expectRestoredDownload(t, result.AttachmentPath)

	operator.exec(t, "ALTER ROLE attachments_worker LOGIN")
	cfg := cleanupConfig(t, s.database, bucket)
	cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
	report, err := openCleanup(t, cfg)(t.Context(), 16)
	check(t, err)
	if report.Expired != 0 || report.Deleted != 0 || report.Candidates != 1 || strings.Contains(proxy.Logs.String(), "DELETE") {
		t.Fatal("expected only the abandoned object in the report and no deletion")
	}
	abandoned.expect(t, bucket, true)
	cfg.DeleteObjects = true
	runBatch := openCleanup(t, cfg)
	report, err = runBatch(t.Context(), 16)
	check(t, err)
	if report.Deleted != 1 || !strings.Contains(proxy.Logs.String(), "DELETE") {
		t.Fatal("missing positive control for deletion")
	}
	abandoned.expect(t, bucket, false)
	accepted.expect(t, bucket, true)
	r.expectRestoredDownload(t, result.AttachmentPath)
	check(t, r.Stop())
}

func (s *site) openRestoredDatabase(t *testing.T, operator database) {
	t.Helper()
	operator.exec(t, `REVOKE ALL ON DATABASE attachments FROM PUBLIC;
 GRANT CONNECT ON DATABASE attachments TO attachments_app, attachments_worker, attachments_migrator;
 ALTER ROLE attachments_app IN DATABASE attachments SET search_path = app, pg_temp;
 ALTER ROLE attachments_worker IN DATABASE attachments SET search_path = app, pg_temp;
 ALTER ROLE attachments_migrator IN DATABASE attachments SET search_path = app, pg_temp;
 ALTER DATABASE attachments ALLOW_CONNECTIONS true`)
	s.admin = connect(t, s.cluster.AdminDSN("attachments"))
}

func (s *site) restoreBinding(t *testing.T, id, state string) object {
	t.Helper()
	v := object{body: "abc"}
	check(t, s.admin.QueryRow(t.Context(), `SELECT object_key FROM app.attachment_upload
 WHERE upload_id=$1 AND state=$2 AND expected_size=3 AND expected_sha256=sha256('abc'::bytea)`, id, state).Scan(&v.key))
	return v
}

func (r *replica) expectRestoredDownload(t *testing.T, path string) {
	t.Helper()
	got := probe.SendWith(r.client, r.request(t, "staff", http.MethodGet, path, ""), 4096)
	check(t, got.Err)
	if got.Status != 200 || got.Media != "application/octet-stream" || string(got.Body) != "abc" {
		t.Fatal("staff did not receive the confirmed bytes after recovery")
	}
}
