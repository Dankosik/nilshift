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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
)

func TestAttachmentRestore(t *testing.T) {
	s := newSite(t)
	bucket := seaweed.Start(t)
	proxy := s.storage(t, bucket, nil)
	operator := database{s.cluster, connect(t, s.cluster.AdminDSN("postgres"))}
	s.config.UploadLifetimeSeconds = 12
	r := s.start(t)
	abandoned := s.restoreBinding(t, r.upload(t), "verified")
	id := r.upload(t)
	accepted := s.restoreBinding(t, id, "verified")
	check(t, r.Stop())
	check(t, s.admin.Close(t.Context()))
	operator.exec(t, "CREATE DATABASE verified_copy TEMPLATE attachments ALLOW_CONNECTIONS false")

	s.admin = connect(t, s.cluster.AdminDSN("attachments"))
	var from, confirmedAt, through time.Time
	check(t, s.admin.QueryRow(t.Context(), "SELECT clock_timestamp()").Scan(&from))
	r = s.start(t)
	first := r.send(t, r.confirm(t, id), 200, "")
	var result api.Attachment
	check(t, json.Unmarshal(first.Body, &result, json.RejectUnknownMembers(true)))
	if result.AttachmentID != id || result.AttachmentPath != "/v1/tickets/"+s.ticket+"/attachments/"+id+"/content" {
		t.Fatal("confirmation identified another attachment")
	}
	check(t, r.Stop())
	check(t, s.admin.QueryRow(t.Context(), `SELECT confirmed_at,clock_timestamp()
 FROM app.attachment_upload WHERE upload_id=$1 AND state='confirmed' AND version_id=$2`, id, accepted.id).Scan(&confirmedAt, &through))
	check(t, s.admin.Close(t.Context()))
	operator.exec(t, "ALTER ROLE attachments_worker NOLOGIN")
	operator.exec(t, "ALTER DATABASE attachments ALLOW_CONNECTIONS false")
	operator.exec(t, "ALTER DATABASE attachments RENAME TO confirmed_copy")
	operator.exec(t, "CREATE DATABASE attachments TEMPLATE verified_copy ALLOW_CONNECTIONS false")
	s.openRestoredDatabase(t, operator)
	s.config.AcceptUploads = false
	t.Logf("Attachments owner protecting the entire fixture bucket and database pending history from %s through %s", from, through)
	pgtest.AwaitSQL(t, s.admin, 15*time.Second, 50*time.Millisecond,
		"SELECT bool_and(expires_at <= clock_timestamp()) FROM app.attachment_upload")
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
	report, err := openCleanup(t, cfg).Run(t.Context(), 16)
	check(t, err)
	if !report.Complete || report.Expired != 1 || report.Discrepancies != 0 || report.Deleted != 0 ||
		len(report.Candidates) != 1 || report.Candidates[0].Key != abandoned.key || report.Candidates[0].VersionID != abandoned.id ||
		strings.Contains(proxy.Logs.String(), "DELETE") {
		t.Fatal("expected only the abandoned version in the report and no deletion")
	}
	abandoned.expect(t, bucket, true)
	cfg.DeleteVersions = true
	worker := openCleanup(t, cfg)
	report, err = worker.Run(t.Context(), 16)
	check(t, err)
	if !report.Complete || report.Deleted != 1 || !strings.Contains(proxy.Logs.String(), "DELETE") {
		t.Fatal("missing positive control for deletion")
	}
	abandoned.expect(t, bucket, false)
	accepted.expect(t, bucket, true)
	r.expectRestoredDownload(t, result.AttachmentPath)

	_, err = bucket.Client(bucket.Worker).DeleteObject(t.Context(), &s3.DeleteObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &accepted.key, VersionId: &accepted.id,
	})
	if err != nil {
		t.Fatalf("remove sole version: %T", err)
	}
	accepted.expect(t, bucket, false)
	r.send(t, r.request(t, "staff", http.MethodGet, result.AttachmentPath, ""), 503, "dependency_unavailable")
	replacement := uploadObject(t, bucket, accepted.key)
	unknown := uploadObject(t, bucket, "attachments/"+s.tenant+"/"+uuid.New().String())
	r.send(t, r.request(t, "staff", http.MethodGet, result.AttachmentPath, ""), 503, "dependency_unavailable")
	check(t, r.Stop())
	if strings.Count(r.Output(), "missing_version") < 2 {
		t.Fatal("reader failed to report both missing versions")
	}
	report, err = worker.Run(t.Context(), 16)
	check(t, err)
	if !report.Complete || report.Discrepancies != 2 || report.Deleted != 0 || len(report.Candidates) != 0 {
		t.Fatal("missing row and missing confirmed version must both be retained for review")
	}
	replacement.expect(t, bucket, true)
	unknown.expect(t, bucket, true)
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
	check(t, s.admin.QueryRow(t.Context(), `SELECT object_key,version_id FROM app.attachment_upload
 WHERE upload_id=$1 AND state=$2 AND size=3 AND sha256=sha256('abc'::bytea)`, id, state).Scan(&v.key, &v.id))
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
