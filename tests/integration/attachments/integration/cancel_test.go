//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"example.com/backend/internal/platform/files/filecleanup"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/seaweed"
)

func testCleanupScheduleCancellation(t *testing.T, db database) {
	due := object{key: "attachments/schedule", body: "payload"}
	due.seed(t, db, "verified", true)
	db.exec(t, `CREATE FUNCTION app.hold_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   PERFORM pg_advisory_xact_lock((NEW.next_cleanup_at > now()+interval '1 hour')::int);
   RETURN NEW;
 END $$;
 CREATE TRIGGER hold_schedule BEFORE UPDATE OF next_cleanup_at ON app.attachment_upload
 FOR EACH ROW WHEN (NEW.object_key='attachments/schedule') EXECUTE FUNCTION app.hold_schedule()`)
	t.Cleanup(func() {
		db.cleanupExec(t, `DROP TRIGGER IF EXISTS hold_schedule ON app.attachment_upload; DROP FUNCTION IF EXISTS app.hold_schedule()`)
	})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/" + seaweed.Bucket + "/attachments/lost":
			panic(http.ErrAbortHandler)
		case "/" + seaweed.Bucket + "/attachments/denied":
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	cfg := cleanupHTTPConfig(t, db, srv)
	cfg.Postgres.LockTimeoutMillis = 5000
	cfg.Postgres.StatementTimeoutMillis = 8000
	runBatch := openCleanup(t, cfg)
	observer := connect(t, db.cluster.AdminDSN("attachments"))
	for _, tc := range []struct {
		stage   string
		prior   string
		deleted int
		want    error
	}{
		{"claim", "", 0, context.Canceled},
		{"postpone", "", 1, context.Canceled},
		{"after denial", "attachments/denied", 0, context.Canceled},
		{"after lost reply", "attachments/lost", 0, filecleanup.ErrDeleteUnknown},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			db.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now() WHERE state='expired' AND object_key=$1", due.key)
			if tc.prior != "" {
				prior := object{key: tc.prior, body: "payload"}
				prior.seed(t, db, "verified", true)
				db.exec(t, "UPDATE app.attachment_upload SET state='expired' WHERE object_key=$1", prior.key)
				db.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now()-interval '1 hour' WHERE object_key=$1", prior.key)
			}
			lock := begin(t, db.admin)
			_, err := lock.Exec(t.Context(), "SELECT pg_advisory_xact_lock($1)", tc.deleted)
			check(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			var report filecleanup.Report
			go func() {
				var runErr error
				report, runErr = runBatch(ctx, 2)
				done <- runErr
			}()
			pgtest.AwaitSQL(t, observer, 3*time.Second, 5*time.Millisecond, `SELECT EXISTS(SELECT FROM pg_stat_activity
 WHERE usename='attachments_worker' AND $1::bigint=ANY(pg_blocking_pids(pid)))`, int64(db.admin.PgConn().PID()))
			cancel()
			if err := <-done; !errors.Is(err, tc.want) || report.Deleted != tc.deleted || tc.prior != "" && report.Candidates != 1 {
				t.Fatalf("interrupted %s: %+v %v", tc.stage, report, err)
			}
		})
	}
}

func testCleanupCancellation(t *testing.T, db database, bucket *seaweed.Server) {
	cfg := cleanupConfig(t, db, bucket)
	cfg.DeleteObjects = true
	due := uploadObject(t, bucket, "attachments/cancel")
	due.seed(t, db, "verified", true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	proxy := bucket.Proxy(t, func(res *http.Response) error {
		cancel()
		<-res.Request.Context().Done()
		return res.Request.Context().Err()
	})
	cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
	runBatch := openCleanup(t, cfg)
	short, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if _, err := runBatch(short, 1); !errors.Is(err, context.DeadlineExceeded) || proxy.Requests.Load() != 0 {
		t.Fatalf("short budget: %v", err)
	}
	report, err := runBatch(ctx, 2)
	if report.Deleted != 0 || !errors.Is(err, filecleanup.ErrDeleteUnknown) {
		t.Fatalf("cancelled DELETE: %+v %v", report, err)
	}
	due.expect(t, bucket, false)
	pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, "SELECT state='expired' AND next_cleanup_at>now() FROM app.attachment_upload WHERE object_key=$1", due.key)
}
