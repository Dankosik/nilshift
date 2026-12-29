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

	"example.com/backend/internal/platform/filecleanup"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments/internal/cleanup"
)

func cleanupConfig(t *testing.T, db database, s *seaweed.Server) filecleanup.Config {
	t.Helper()
	dir := t.TempDir()
	check(t, os.WriteFile(dir+"/access", []byte(s.Worker.AccessKeyID), 0o600))
	check(t, os.WriteFile(dir+"/secret", []byte(s.Worker.SecretAccessKey), 0o600))
	return filecleanup.Config{
		Postgres:        db.cluster.Config("attachments_worker"),
		HistoryVerified: true, S3: s3store.Config{
			Endpoint: s.Endpoint, CAFile: s.CAFile, Region: seaweed.Region, Bucket: seaweed.Bucket,
			AccessKeyIDFile: dir + "/access", SecretAccessKeyFile: dir + "/secret", RequestTimeoutMillis: 2000,
		},
	}
}

func openCleanup(t *testing.T, cfg filecleanup.Config) *filecleanup.Worker {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "attachments", cfg.Postgres)
	check(t, err)
	t.Cleanup(pool.Close)
	var worker *filecleanup.Worker
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		client, err := cleanup.Open(scope, cfg)
		worker = client
		return err
	})
	t.Cleanup(func() { check(t, life.Close(context.WithoutCancel(t.Context()))) })
	check(t, err)
	check(t, worker.Bind(ctx, pool))
	return worker
}

func cleanupHTTPConfig(t *testing.T, db database, server *httptest.Server) filecleanup.Config {
	t.Helper()
	dir := t.TempDir()
	check(t, os.WriteFile(dir+"/ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(dir+"/access", []byte(rand.Text()), 0o600))
	check(t, os.WriteFile(dir+"/secret", []byte(rand.Text()), 0o600))
	return filecleanup.Config{
		Postgres:        db.cluster.Config("attachments_worker"),
		HistoryVerified: true, DeleteObjects: true,
		S3: s3store.Config{
			Endpoint: server.URL, CAFile: dir + "/ca", Region: seaweed.Region, Bucket: seaweed.Bucket,
			AccessKeyIDFile: dir + "/access", SecretAccessKeyFile: dir + "/secret", RequestTimeoutMillis: 2000,
		},
	}
}

func TestExpiryCommitUnknown(t *testing.T) {
	db := newDatabase(t)
	due := object{key: "attachments/" + rand.Text(), body: rand.Text()}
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

func stoppedRiver(t *testing.T, db database, s *seaweed.Server, cfg filecleanup.Config, key string) {
	t.Helper()
	bin := t.TempDir() + "/worker"
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, "../cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("worker build: %v %s", err, out)
	}
	proxy := s.Proxy(t, nil)
	cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
	path := t.TempDir() + "/worker.yaml"
	configure := func(c filecleanup.Config) {
		raw, err := json.Marshal(c)
		check(t, err)
		check(t, os.WriteFile(path, raw, 0o600))
	}
	start := func() *probe.Process { return probe.StartProcess(t, probe.ProcessConfig{}, bin, "-f", path) }
	v := uploadObject(t, s, key)
	v.seed(t, db, "verified", true)
	preview := cfg
	preview.DeleteObjects = false
	configure(preview)
	viewer := start()
	pgtest.AwaitSQLWhileRunning(t, db.admin, viewer, 15*time.Second, 25*time.Millisecond,
		"SELECT EXISTS(SELECT FROM app.river_job WHERE kind='attachment_reconcile_v1' AND state='completed')")
	check(t, viewer.Stop())
	if logs := viewer.Output(); !strings.Contains(logs, "attachment cleanup") || strings.Contains(logs, "oldest_due_seconds") {
		t.Fatal("missing preview or reported unmeasured backlog age")
	}
	configure(cfg)
	var pending int64
	check(t, db.admin.QueryRow(t.Context(), `INSERT INTO app.river_job (kind,queue,args,max_attempts)
        VALUES('attachment_reconcile_v1','attachments','{}',5) RETURNING id`).Scan(&pending))
	db.exec(t, "ALTER ROLE attachments_worker NOLOGIN")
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
        EXISTS(SELECT FROM app.river_job WHERE id=$1 AND errors[1]->>'error'='attachment_delete_unknown')
        FROM app.attachment_upload WHERE object_key=$2`, pending, key)
	check(t, failing.Stop())
	v.expect(t, s, true)
	proxy.Offline.Store(false)
	db.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now() WHERE object_key=$1", key)
	db.exec(t, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE state='retryable'`)
	resumed := start()
	pgtest.AwaitSQLWhileRunning(t, db.admin, resumed, 15*time.Second, 25*time.Millisecond, `SELECT
        (SELECT state='completed' FROM app.river_job WHERE id=$1)
        AND EXISTS(SELECT FROM app.attachment_upload WHERE object_key=$2 AND state='expired' AND next_cleanup_at>now()+interval '1 hour')`, pending, key)
	check(t, resumed.Stop())
	v.expect(t, s, false)
	var attempt int
	check(t, db.admin.QueryRow(t.Context(), `SELECT attempt FROM app.river_job WHERE id=$1`, pending).Scan(&attempt))
	expectCleanupProgress(t, failing.Output(), pending, 1, "attachment_delete_unknown")
	expectCleanupProgress(t, resumed.Output(), pending, attempt, "ok")
	var records string
	check(t, db.admin.QueryRow(t.Context(), `SELECT string_agg(args::text||errors::text,'') FROM app.river_job`).Scan(&records))
	logs := stopped.Output() + failing.Output() + resumed.Output() + records + proxy.Logs.String()
	if !strings.Contains(logs, "attachment_delete_unknown") || !strings.Contains(logs, "attachment cleanup") {
		t.Fatal("missing worker diagnostics")
	}
	for _, marker := range []string{key, v.body, proxy.Endpoint, s.Worker.AccessKeyID, s.Worker.SecretAccessKey} {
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
			Message  string `json:"msg"`
			JobID    int64  `json:"job_id"`
			Attempt  int    `json:"attempt"`
			Outcome  string `json:"outcome"`
			Deleting bool   `json:"deleting"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Message == "attachment cleanup" &&
			event.JobID == jobID && event.Attempt == attempt && event.Outcome == outcome {
			if !event.Deleting || !strings.Contains(line, "oldest_due_seconds") {
				t.Fatal("missing cleanup mode or measured backlog age")
			}
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("got %d cleanup progress events for job %d attempt %d with outcome %q", matches, jobID, attempt, outcome)
	}
}

type object struct{ key, body string }

func uploadObject(t *testing.T, s *seaweed.Server, key string) object {
	t.Helper()
	body := rand.Text()
	_, err := s.Client(s.API).PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &key, Body: strings.NewReader(body), IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		t.Fatalf("fixture PUT: %T", err)
	}
	return object{key, body}
}

func (v object) expect(t *testing.T, s *seaweed.Server, present bool) {
	t.Helper()
	out, err := s.Client(s.API).GetObject(t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &v.key,
	})
	if err != nil {
		failure, ok := errors.AsType[smithy.APIError](err)
		if !present && ok && failure.ErrorCode() == "NoSuchKey" {
			return
		}
		t.Fatalf("unexpected GET error: %T", err)
	}
	data, err := io.ReadAll(out.Body)
	check(t, out.Body.Close())
	check(t, err)
	if !present || string(data) != v.body {
		t.Fatalf("wrong content, want present=%t", present)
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
	db.exec(t, `UPDATE app.attachment_upload SET state='verified' WHERE object_key=$1`, v.key)
	if state == "confirmed" {
		db.exec(t, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=created_at WHERE object_key=$1`, v.key)
	}
}

func TestAttachmentCleanup(t *testing.T) {
	db := newDatabase(t)
	bucket := seaweed.Start(t)
	cfg := cleanupConfig(t, db, bucket)
	ctx := t.Context()
	confirmed := uploadObject(t, bucket, "attachments/confirmed")
	confirmed.seed(t, db, "confirmed", true)
	active := uploadObject(t, bucket, "attachments/active")
	active.seed(t, db, "open", false)
	unknown := uploadObject(t, bucket, "attachments/unknown")
	due := uploadObject(t, bucket, "attachments/abandoned")
	due.seed(t, db, "verified", true)
	preview, err := openCleanup(t, cfg).Run(ctx, 5)
	check(t, err)
	if preview.Candidates != 1 || preview.Expired != 0 || preview.Deleted != 0 {
		t.Fatal("preview changed state or reported the wrong candidates")
	}
	due.expect(t, bucket, true)
	pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, "SELECT state='verified' AND next_cleanup_at IS NULL FROM app.attachment_upload WHERE object_key=$1", due.key)
	cfg.DeleteObjects = true
	cfg.S3.RequestTimeoutMillis = 9999
	var dropped atomic.Bool
	proxy := bucket.Proxy(t, func(res *http.Response) error {
		if res.Request.Method != http.MethodDelete || res.Request.URL.Query().Has("versionId") {
			t.Error("expected key-only delete")
		}
		if !dropped.Swap(true) {
			return errors.New("lost DELETE response")
		}
		return nil
	})
	cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
	failed, err := openCleanup(t, cfg).Run(ctx, 5)
	if !errors.Is(err, filecleanup.ErrDeleteUnknown) || failed.Expired != 1 || failed.Deleted != 0 || !dropped.Load() {
		t.Fatalf("missing uncertain deletion: %+v %v", failed, err)
	}
	due.expect(t, bucket, false)
	pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, "SELECT state='expired' AND next_cleanup_at>now() FROM app.attachment_upload WHERE object_key=$1", due.key)
	retry := func() {
		t.Helper()
		db.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now() WHERE object_key=$1", due.key)
		result, err := openCleanup(t, cfg).Run(ctx, 5)
		check(t, err)
		if result.Deleted != 1 || result.Candidates != 1 {
			t.Fatalf("wrong retry: %+v", result)
		}
		pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, "SELECT next_cleanup_at>now()+interval '1 hour' FROM app.attachment_upload WHERE object_key=$1", due.key)
	}
	retry()
	late := uploadObject(t, bucket, due.key)
	retry()
	late.expect(t, bucket, false)
	confirmed.expect(t, bucket, true)
	active.expect(t, bucket, true)
	unknown.expect(t, bucket, true)
	if proxy.Requests.Load() != 3 {
		t.Fatal("unexpected storage access")
	}
	stoppedRiver(t, db, bucket, cfg, "attachments/stopped")
}

func TestCleanupDenialAfterLostReply(t *testing.T) {
	db := newDatabase(t)
	for _, key := range []string{"attachments/one", "attachments/two"} {
		object{key: key, body: "payload"}.seed(t, db, "verified", true)
	}
	var requests atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	worker := openCleanup(t, cleanupHTTPConfig(t, db, srv))
	report, err := worker.Run(t.Context(), 2)
	if !errors.Is(err, filecleanup.ErrDeleteUnknown) || report.Candidates != 2 || report.Deleted != 0 || requests.Load() != 2 {
		t.Fatalf("lost reply followed by denial: %+v requests=%d err=%v", report, requests.Load(), err)
	}
}

func TestCleanupClaims(t *testing.T) {
	db := newDatabase(t)
	ctx := t.Context()
	stalled := object{key: "attachments/stalled", body: "a"}
	healthy := object{key: "attachments/healthy", body: "b"}
	for _, v := range []object{stalled, healthy} {
		v.seed(t, db, "open", true)
	}
	db.exec(t, "UPDATE app.attachment_upload SET state='expired'")
	db.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now()-interval '1 hour' WHERE object_key=$1", stalled.key)
	started, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Error("wrong cleanup method")
		}
		if strings.HasSuffix(r.URL.Path, stalled.key) {
			if !first.CompareAndSwap(false, true) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	cfg := cleanupHTTPConfig(t, db, srv)
	a, b := openCleanup(t, cfg), openCleanup(t, cfg)
	done := make(chan error, 1)
	go func() { _, err := a.Run(ctx, 1); done <- err }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("first claim: %v", err)
	}
	db.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now()-interval '1 hour' WHERE object_key=$1", stalled.key)
	report, err := b.Run(ctx, 2)
	close(release)
	check(t, <-done)
	if !errors.Is(err, filecleanup.ErrDeleteDenied) || report.Deleted != 1 || report.Candidates != 2 || report.OldestDueSeconds < 3600 {
		t.Fatalf("failure blocked the next key: %+v %v", report, err)
	}
	var ok bool
	check(t, db.admin.QueryRow(ctx, `SELECT bool_and((object_key=$1)=(next_cleanup_at<now()+interval '1 hour')) FROM app.attachment_upload`, stalled.key).Scan(&ok))
	if !ok {
		t.Fatal("stale worker replaced a newer retry")
	}
}
