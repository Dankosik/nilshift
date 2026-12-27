//go:build integration

package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/versionsweep"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
)

func cleanupConfig(t *testing.T, db database, s *seaweed.Server) cleanup.Config {
	t.Helper()
	dir := t.TempDir()
	check(t, os.WriteFile(dir+"/access", []byte(s.Worker.AccessKeyID), 0o600))
	check(t, os.WriteFile(dir+"/secret", []byte(s.Worker.SecretAccessKey), 0o600))
	return cleanup.Config{
		Postgres:        db.cluster.Config("attachments_worker"),
		HistoryVerified: true, S3: s3store.Config{
			Endpoint: s.Endpoint, CAFile: s.CAFile, Region: seaweed.Region, Bucket: seaweed.Bucket,
			AccessKeyIDFile: dir + "/access", SecretAccessKeyFile: dir + "/secret", RequestTimeoutMillis: 2000,
		},
	}
}

func openCleanup(t *testing.T, cfg cleanup.Config) *versionsweep.Reconciler {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "attachments", cfg.Postgres)
	check(t, err)
	t.Cleanup(pool.Close)
	var prepared *versionsweep.Prepared
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		client, err := versionsweep.Prepare(scope, cfg.Config)
		prepared = client
		return err
	})
	t.Cleanup(func() { check(t, life.Close(context.WithoutCancel(t.Context()))) })
	check(t, err)
	worker, err := cleanup.Open(ctx, pool, prepared)
	check(t, err)
	return worker
}

func cleanupHTTPConfig(t *testing.T, db database, server *httptest.Server) cleanup.Config {
	t.Helper()
	dir := t.TempDir()
	check(t, os.WriteFile(dir+"/ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(dir+"/access", []byte(rand.Text()), 0o600))
	check(t, os.WriteFile(dir+"/secret", []byte(rand.Text()), 0o600))
	return cleanup.Config{
		Postgres:        db.cluster.Config("attachments_worker"),
		HistoryVerified: true, DeleteVersions: true,
		S3: s3store.Config{
			Endpoint: server.URL, CAFile: dir + "/ca", Region: seaweed.Region, Bucket: seaweed.Bucket,
			AccessKeyIDFile: dir + "/access", SecretAccessKeyFile: dir + "/secret", RequestTimeoutMillis: 2000,
		},
	}
}

func TestExpiryCommitUnknown(t *testing.T) {
	db := newDatabase(t)
	due := object{key: "attachments/" + rand.Text(), id: rand.Text(), body: rand.Text()}
	due.seed(t, db, "verified", true)
	var requests atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(server.Close)
	cfg := cleanupHTTPConfig(t, db, server)
	gate := db.cluster.Gate(t, "attachments_worker")
	cfg.Postgres = gate.Config
	cfg.Postgres.LockTimeoutMillis = 8000
	cfg.Postgres.StatementTimeoutMillis = 8000
	cfg.Postgres.ConnectTimeoutMillis = 3000
	w := openCleanup(t, cfg)
	db.exec(t, `CREATE FUNCTION app.hold_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(73); RETURN NEW; END $$;
        CREATE CONSTRAINT TRIGGER hold_expiry AFTER UPDATE ON app.attachment_upload
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.state='expired')
        EXECUTE FUNCTION app.hold_expiry()`)
	observer := connect(t, db.cluster.AdminDSN("attachments"))
	lock := begin(t, db.admin)
	_, err := lock.Exec(t.Context(), "SELECT pg_advisory_xact_lock(73)")
	check(t, err)
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	go func() { _, err := w.Run(ctx, 1); done <- err }()
	pgtest.AwaitSQL(t, observer, 5*time.Second, 5*time.Millisecond, `SELECT EXISTS(SELECT FROM pg_stat_activity
        WHERE usename='attachments_worker' AND lower(query)='commit' AND $1::bigint=ANY(pg_blocking_pids(pid)))`, int64(db.admin.PgConn().PID()))
	gate.Hold()
	check(t, lock.Commit(t.Context()))
	gate.Wait(t)
	gate.Drop()
	if err := <-done; !errors.Is(err, postgres.ErrCommitUnknown) {
		t.Fatalf("expected unknown commit, got %v", err)
	}
	pgtest.AwaitSQL(t, observer, time.Second, time.Millisecond, `SELECT count(*)=1 FROM app.attachment_upload WHERE state='expired'`)
	if _, err := w.Run(ctx, 1); err == nil || requests.Load() != 0 {
		t.Fatal("cleanup continued without the primary")
	}
}

func TestSweepDatabaseStage(t *testing.T) {
	db := newDatabase(t)
	version := object{key: "attachments/database-stage", id: "v1", body: "fixture"}
	var deletes atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Query().Has("versions"):
			_, _ = io.WriteString(w, `<ListVersionsResult><IsTruncated>false</IsTruncated>
 <Version><Key>attachments/database-stage</Key><VersionId>v1</VersionId></Version></ListVersionsResult>`)
		case r.Method == http.MethodDelete && r.URL.Path == "/"+seaweed.Bucket+"/"+version.key && r.URL.Query().Get("versionId") == version.id:
			deletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Error("unexpected S3 request")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	worker := openCleanup(t, cleanupHTTPConfig(t, db, server))

	for _, tc := range []struct{ stage, permission string }{
		{"expire", "UPDATE (state) ON app.attachment_upload"},
		{"load_cursor", "SELECT ON app.attachment_scan"},
		{"lookup_state", "SELECT (version_id) ON app.attachment_upload"},
		{"save_cursor", "UPDATE (revision) ON app.attachment_scan"},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			if tc.stage == "save_cursor" {
				version.seed(t, db, "verified", true)
			}
			db.exec(t, "REVOKE "+tc.permission+" FROM attachments_worker")
			defer db.exec(t, "GRANT "+tc.permission+" TO attachments_worker")

			report, err := worker.Run(t.Context(), 1)
			reason, ok := errors.AsType[interface {
				error
				JobReason() string
			}](err)
			if !ok || reason.JobReason() != "version_database_failure" || string(report.DatabaseStage) != tc.stage {
				t.Fatalf("stage %q, error %v", report.DatabaseStage, err)
			}
			if report.Pages != 0 || report.Complete {
				t.Fatal("database failure advanced the cursor")
			}
			if tc.stage == "save_cursor" {
				if report.Expired != 1 || report.Deleted != 1 || len(report.Candidates) != 1 {
					t.Fatal("cursor write failure lost the effects already reported")
				}
				if deletes.Load() != 1 || report.Candidates[0] != (s3store.Version{Key: version.key, VersionID: version.id}) {
					t.Fatal("expected the candidate and acknowledged deletion of its exact version")
				}
			} else if report.Expired != 0 || report.Deleted != 0 || len(report.Candidates) != 0 || deletes.Load() != 0 {
				t.Fatal("failure before candidate selection reported new effects")
			}
		})
	}
}

func overlapCleanup(t *testing.T, s *seaweed.Server, cfg cleanup.Config, accepted object) {
	t.Helper()
	extra := uploadObject(t, s, accepted.key)
	var via atomic.Pointer[seaweed.Proxy]
	proxy := s.Proxy(t, func(res *http.Response) error {
		if res.Request.Method == http.MethodHead && res.Request.URL.Query().Get("versionId") == accepted.id {
			via.Load().Offline.Store(true)
		}
		return nil
	})
	via.Store(proxy)
	restricted := cfg
	restricted.S3.Endpoint, restricted.S3.CAFile = proxy.Endpoint, proxy.CAFile
	report, err := openCleanup(t, restricted).Run(t.Context(), 32)
	if err == nil || err.Error() != "version_delete_unknown" || !strings.Contains(proxy.Logs.String(), "DELETE offline") || report.Complete {
		t.Fatal("DELETE unavailable after verifying accepted version")
	}
	extra.expect(t, s, true)
	accepted.expect(t, s, true)
	var once atomic.Bool
	arrived, release := make(chan struct{}), make(chan struct{})
	held := s.Proxy(t, func(res *http.Response) error {
		if res.Request.Method == http.MethodHead && !once.Swap(true) {
			close(arrived)
			select {
			case <-release:
			case <-res.Request.Context().Done():
				return res.Request.Context().Err()
			}
		}
		return nil
	})
	restricted.S3.Endpoint, restricted.S3.CAFile = held.Endpoint, held.CAFile
	slow := openCleanup(t, restricted)
	fast := openCleanup(t, cfg)
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var slowReport versionsweep.Report
	go func() {
		var err error
		slowReport, err = slow.Run(ctx, 1)
		done <- err
	}()
	select {
	case <-arrived:
	case <-ctx.Done():
		t.Fatal("worker never checked V1")
	case err := <-done:
		t.Fatalf("worker did not wait for V1 proof: %v", err)
	}
	report, err = fast.Run(ctx, 1)
	close(release)
	check(t, err)
	check(t, <-done)
	if report.Deleted != 1 {
		t.Fatal("second worker missed the extra version")
	}
	if slowReport.Pages != 0 || slowReport.Complete {
		t.Fatal("worker advanced the scan after losing the revision update")
	}
	extra.expect(t, s, false)
	accepted.expect(t, s, true)
}

func stoppedRiver(t *testing.T, db database, s *seaweed.Server, cfg cleanup.Config, key string) {
	t.Helper()
	bin := t.TempDir() + "/worker"
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, "../cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("worker build: %v %s", err, out)
	}
	proxy := s.Proxy(t, nil)
	cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
	raw, err := json.Marshal(cfg)
	check(t, err)
	path := t.TempDir() + "/worker.yaml"
	check(t, os.WriteFile(path, raw, 0o600))
	start := func() *probe.Process { return probe.StartProcess(t, probe.ProcessConfig{}, bin, "-f", path) }
	var pending int64
	check(t, db.admin.QueryRow(t.Context(), `INSERT INTO app.river_job (kind,queue,args,max_attempts)
        VALUES('attachment_reconcile_v1','attachments','{}',5) RETURNING id`).Scan(&pending))
	db.exec(t, "ALTER ROLE attachments_worker NOLOGIN")
	v := uploadObject(t, s, key)
	v.seed(t, db, "verified", true)
	stopped := start()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := stopped.WaitContext(ctx); err == nil || ctx.Err() != nil || proxy.Requests.Load() != 0 {
		t.Fatal("worker was not isolated")
	}
	pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, `SELECT state='verified' AND
        (SELECT attempt=0 FROM app.river_job WHERE id=$1) FROM app.attachment_upload WHERE object_key=$2`, pending, key)
	v.expect(t, s, true)
	db.exec(t, "ALTER ROLE attachments_worker LOGIN")
	proxy.Offline.Store(true)
	failing := start()
	pgtest.AwaitSQLWhileRunning(t, db.admin, failing, 15*time.Second, 25*time.Millisecond, `SELECT state='expired' AND
        EXISTS(SELECT FROM app.river_job WHERE id=$1 AND errors[1]->>'error'='version_list_failure')
        FROM app.attachment_upload WHERE object_key=$2`, pending, key)
	check(t, failing.Stop())
	v.expect(t, s, true)
	proxy.Offline.Store(false)
	db.exec(t, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE state='retryable'`)
	resumed := start()
	pgtest.AwaitSQLWhileRunning(t, db.admin, resumed, 15*time.Second, 25*time.Millisecond, `SELECT
        (SELECT state='completed' FROM app.river_job WHERE id=$1)
        AND EXISTS(SELECT FROM app.river_job WHERE id<>$1 AND kind='attachment_reconcile_v1' AND state='completed')
        AND (SELECT completed_at IS NOT NULL AND deleting AND key_marker IS NULL FROM app.attachment_scan)`, pending)
	check(t, resumed.Stop())
	v.expect(t, s, false)
	var attempt int
	check(t, db.admin.QueryRow(t.Context(), `SELECT attempt FROM app.river_job WHERE id=$1`, pending).Scan(&attempt))
	expectCleanupProgress(t, failing.Output(), pending, 1, "version_list_failure")
	expectCleanupProgress(t, resumed.Output(), pending, attempt, "ok")
	var records string
	check(t, db.admin.QueryRow(t.Context(), `SELECT string_agg(args::text||errors::text,'') FROM app.river_job`).Scan(&records))
	logs := stopped.Output() + failing.Output() + resumed.Output() + records + proxy.Logs.String()
	if !strings.Contains(logs, "version_list_failure") || !strings.Contains(logs, "version reconciliation") {
		t.Fatal("missing worker diagnostics")
	}
	for _, marker := range []string{v.id, key, v.body, proxy.Endpoint, s.Worker.AccessKeyID, s.Worker.SecretAccessKey} {
		if strings.Contains(logs, marker) {
			t.Fatal("private value in worker diagnostics")
		}
	}
}

func expectCleanupProgress(t *testing.T, logs string, jobID int64, attempt int, outcome string) {
	t.Helper()
	matches := 0
	for line := range strings.SplitSeq(logs, "\n") {
		var event struct {
			Message     string `json:"msg"`
			JobID       int64  `json:"job_id"`
			Attempt     int    `json:"attempt"`
			Outcome     string `json:"outcome"`
			CursorTable string `json:"cursor_table"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Message == "version reconciliation" &&
			event.JobID == jobID && event.Attempt == attempt && event.Outcome == outcome {
			if event.CursorTable != "app.attachment_scan" {
				t.Fatalf("cleanup progress event for job %d attempt %d did not identify the attachment cursor", jobID, attempt)
			}
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("got %d cleanup progress events for job %d attempt %d with outcome %q", matches, jobID, attempt, outcome)
	}
}

type object struct{ key, id, body string }

func uploadObject(t *testing.T, s *seaweed.Server, key string) object {
	t.Helper()
	body := rand.Text()
	out, err := s.Client(s.API).PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &key, Body: strings.NewReader(body),
	})
	if err != nil || aws.ToString(out.VersionId) == "" {
		t.Fatalf("fixture PUT: %T", err)
	}
	return object{key, *out.VersionId, body}
}

func (v object) expect(t *testing.T, s *seaweed.Server, present bool) {
	t.Helper()
	out, err := s.Client(s.API).GetObject(t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &v.key, VersionId: &v.id,
	})
	if err != nil {
		failure, ok := errors.AsType[smithy.APIError](err)
		if !present && ok && (failure.ErrorCode() == "NoSuchVersion" || failure.ErrorCode() == "NoSuchKey") {
			return
		}
		t.Fatalf("unexpected GET error: %T", err)
	}
	data, err := io.ReadAll(out.Body)
	check(t, out.Body.Close())
	check(t, err)
	if !present || aws.ToString(out.VersionId) != v.id || string(data) != v.body {
		t.Fatalf("wrong version or content, want present=%t", present)
	}
}

func (v object) seed(t *testing.T, db database, state string, due bool) {
	t.Helper()
	db.exec(t, `WITH ticket AS (INSERT INTO app.ticket VALUES(gen_random_uuid(),gen_random_uuid()) RETURNING tenant_id,ticket_id)
        INSERT INTO app.attachment_upload(tenant_id,ticket_id,upload_id,created_by,object_key,expected_size,expected_sha256,display_name,created_at,expires_at)
        SELECT tenant_id,ticket_id,gen_random_uuid(),gen_random_uuid(),$1,octet_length($2::bytea),sha256($2),'fixture',
        now()-interval '2 hours',now()+CASE WHEN $3 THEN interval '-1 hour' ELSE interval '1 hour' END FROM ticket`, v.key, []byte(v.body), due)
	if state == "open" {
		return
	}
	db.exec(t, `UPDATE app.attachment_upload SET state='verified',version_id=$2,size=expected_size,sha256=expected_sha256 WHERE object_key=$1`, v.key, v.id)
	if state == "confirmed" {
		db.exec(t, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=created_at WHERE object_key=$1`, v.key)
	}
}

func TestAttachmentCleanup(t *testing.T) {
	db := newDatabase(t)
	s := seaweed.Start(t)
	cfg := cleanupConfig(t, db, s)
	prefix := "attachments/" + rand.Text() + "/"
	first := uploadObject(t, s, prefix+"a")
	first.seed(t, db, "verified", true)
	extra := uploadObject(t, s, first.key)
	neighbor := uploadObject(t, s, first.key+"-neighbor")
	neighbor.seed(t, db, "verified", false)
	active := uploadObject(t, s, prefix+"b")
	active.seed(t, db, "open", false)
	accepted := uploadObject(t, s, prefix+"c")
	accepted.seed(t, db, "confirmed", false)
	late := uploadObject(t, s, accepted.key)
	lost := uploadObject(t, s, prefix+"d")
	lost.seed(t, db, "confirmed", false)
	orphan := uploadObject(t, s, lost.key)
	_, err := s.Client(s.Worker).DeleteObject(t.Context(), &s3.DeleteObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &lost.key, VersionId: &lost.id,
	})
	if err != nil {
		t.Fatalf("remove fixture version: %T", err)
	}
	unknown := uploadObject(t, s, prefix+"e")
	last := uploadObject(t, s, prefix+"z")
	last.seed(t, db, "open", true)
	retained := []object{neighbor, active, accepted, orphan, unknown}
	candidates := []object{first, extra, late, last}

	t.Run("report", func(t *testing.T) {
		worker := openCleanup(t, cfg)
		report, err := worker.Run(t.Context(), 1)
		check(t, err)
		if report.Complete || report.Pages != 1 || report.Expired != 2 {
			t.Fatal("one page completed the scan")
		}
		pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, `SELECT completed_at IS NULL AND key_marker=$1 AND version_marker=$2 FROM app.attachment_scan`, first.key, extra.id)
		rest, err := openCleanup(t, cfg).Run(t.Context(), 32)
		check(t, err)
		if !rest.Complete || rest.Discrepancies != 2 || rest.Deleted != 0 {
			t.Fatalf("incomplete or unexpected report, discrepancies %d", rest.Discrepancies)
		}
		want := map[string]string{}
		for _, v := range candidates {
			want[v.id] = v.key
			v.expect(t, s, true)
		}
		for _, v := range append(report.Candidates, rest.Candidates...) {
			if want[v.VersionID] != v.Key {
				t.Fatal("unexpected candidate")
			}
			delete(want, v.VersionID)
		}
		if len(want) != 0 {
			t.Fatal("missing candidates")
		}
		for _, v := range retained {
			v.expect(t, s, true)
		}
	})
	cfg.DeleteVersions = true
	t.Run("delete response lost", func(t *testing.T) {
		var dropped atomic.Bool
		proxy := s.Proxy(t, func(res *http.Response) error {
			if res.Request.Method == http.MethodDelete && res.StatusCode == http.StatusNoContent && !dropped.Swap(true) {
				return errors.New("delete response lost")
			}
			return nil
		})
		interrupted := cfg
		interrupted.S3.Endpoint, interrupted.S3.CAFile = proxy.Endpoint, proxy.CAFile
		report, err := openCleanup(t, interrupted).Run(t.Context(), 1)
		if err == nil || err.Error() != "version_delete_unknown" || !dropped.Load() {
			t.Fatal("lost DELETE response was not reported")
		}
		if report.Complete || report.Pages != 0 || report.Deleted != 0 || len(report.Candidates) != 1 ||
			report.Candidates[0].Key != extra.key || report.Candidates[0].VersionID != extra.id {
			t.Fatal("partial report lost the candidate or counted the unacknowledged DELETE")
		}
		extra.expect(t, s, false)
		first.expect(t, s, true)
	})
	t.Run("resume and wrap", func(t *testing.T) {
		w := openCleanup(t, cfg)
		report, err := w.Run(t.Context(), 1)
		check(t, err)
		if report.Complete || report.LastComplete != nil || report.Pages != 1 || report.Deleted != 1 {
			t.Fatal("deleting the first version must repeat the first page")
		}
		pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, `SELECT deleting AND completed_at IS NULL AND key_marker IS NULL AND version_marker IS NULL FROM app.attachment_scan`)
		report, err = w.Run(t.Context(), 1)
		check(t, err)
		pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, `SELECT deleting AND completed_at IS NULL AND key_marker IS NOT NULL FROM app.attachment_scan`)
		if report.Complete || report.Pages != 1 || report.Deleted != 0 {
			t.Fatal("restart skipped a version at the page boundary")
		}
		first.expect(t, s, false)
		oldPut := uploadObject(t, s, first.key)
		restarted := openCleanup(t, cfg)
		for range 20 {
			report, err = restarted.Run(t.Context(), 1)
			check(t, err)
			if report.Deleted != 0 && (report.Complete || report.LastComplete != nil) {
				t.Fatal("deletion must preserve the scan position")
			}
			if report.Complete {
				break
			}
		}
		if !report.Complete || report.LastComplete == nil {
			t.Fatal("never reached last page")
		}
		oldPut.expect(t, s, true)
		for _, v := range candidates {
			v.expect(t, s, false)
		}
		report, err = restarted.Run(t.Context(), 32)
		check(t, err)
		if !report.Complete || report.Deleted != 1 {
			t.Fatal("missed late PUT")
		}
		oldPut.expect(t, s, false)
		for _, v := range retained {
			v.expect(t, s, true)
		}
	})
	t.Run("refused delete and overlap", func(t *testing.T) {
		overlapCleanup(t, s, cfg, accepted)
	})
	t.Run("stopped and resumed river", func(t *testing.T) {
		stoppedRiver(t, db, s, cfg, prefix+"stop")
		for _, v := range retained {
			v.expect(t, s, true)
		}
	})
}
