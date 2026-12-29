//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments/internal/cleanup"
)

var (
	apiBin    string
	workerBin string
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "attachments-bins-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	apiBin = filepath.Join(dir, "api")
	workerBin = filepath.Join(dir, "worker")
	for _, target := range []struct{ bin, pkg string }{
		{apiBin, "../cmd/api"},
		{workerBin, "../cmd/worker"},
	} {
		if out, err := exec.CommandContext(context.Background(), "go", "build", "-mod=readonly", "-o", target.bin, target.pkg).CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "build %s: %v\n%s\n", target.pkg, err, out)
			_ = os.RemoveAll(dir)
			os.Exit(1)
		}
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func TestAttachments(t *testing.T) {
	bucket := seaweed.Start(t)
	db := newDatabase(t)
	for _, tc := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"upload_schema", func(t *testing.T) { testUploadSchema(t, db) }},
		{"cleanup_access", func(t *testing.T) { testCleanupAccess(t, db) }},
		{"cleanup_preview_read_only", func(t *testing.T) { testCleanupPreviewReadOnly(t, db) }},
		{"cleanup_schedule_cancellation", func(t *testing.T) { testCleanupScheduleCancellation(t, db) }},
		{"cleanup_cancellation", func(t *testing.T) { testCleanupCancellation(t, db, bucket) }},
		{"expiry_commit_unknown", func(t *testing.T) { testExpiryCommitUnknown(t, db) }},
		{"attachment_cleanup", func(t *testing.T) { testAttachmentCleanup(t, db, bucket) }},
		{"cleanup_denial_after_lost_reply", func(t *testing.T) { testCleanupDenialAfterLostReply(t, db) }},
		{"cleanup_claims", func(t *testing.T) { testCleanupClaims(t, db) }},
		{"upload_content", func(t *testing.T) { testUploadContent(t, db, bucket) }},
		{"late_put", func(t *testing.T) { testLatePut(t, db, bucket) }},
		{"download", func(t *testing.T) { testDownload(t, db, bucket) }},
		{"smaller_admission_keeps_prior_files", func(t *testing.T) { testSmallerAdmissionKeepsPriorFiles(t, db, bucket) }},
		{"attachment_journey", func(t *testing.T) { testAttachmentJourney(t, db, bucket) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db.reset(t)
			tc.run(t)
		})
	}
	t.Run("attachment_restore", func(t *testing.T) { testAttachmentRestore(t, bucket) })
	t.Run("upgrade_objects", func(t *testing.T) { testUpgradeObjects(t, bucket) })
}

type database struct {
	cluster *pgtest.Cluster
	admin   *pgx.Conn
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		check(t, conn.Close(ctx))
	})
	return conn
}

func newDatabase(t *testing.T) database {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "attachments", "app,worker")
	return database{cluster, connect(t, cluster.AdminDSN("attachments"))}
}

func (db database) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := db.admin.Exec(t.Context(), sql, args...)
	check(t, err)
}

func (db database) cleanupExec(t *testing.T, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	_, err := db.admin.Exec(ctx, sql, args...)
	check(t, err)
}

func (db database) reset(t *testing.T) {
	t.Helper()
	db.exec(t, `TRUNCATE app.attachment_upload, app.request_receipt, app.ticket_member, app.ticket,
 app.account, app.river_job, app.river_queue, app.river_leader RESTART IDENTITY CASCADE`)
}

func reject(t *testing.T, db *pgx.Conn, code, sql string, args ...any) {
	t.Helper()
	_, err := db.Exec(t.Context(), sql, args...)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != code {
		t.Fatalf("want SQLSTATE %s, got %v", code, err)
	}
}

func testUploadSchema(t *testing.T, db database) {
	db.exec(t, "GRANT SELECT(response) ON app.request_receipt TO attachments_worker")
	t.Cleanup(func() { db.cleanupExec(t, "REVOKE SELECT(response) ON app.request_receipt FROM attachments_worker") })
	if out, err := db.cluster.Migration(t, "..", "attachments").CombinedOutput(); err == nil || string(out) != "migration_postconditions check=receipts cause=\"expected true\"\n" {
		t.Fatalf("receipt exposed to worker: %v %s", err, out)
	}
	db.exec(t, "REVOKE SELECT(response) ON app.request_receipt FROM attachments_worker")
	if out, err := db.cluster.Migration(t, "..", "attachments").CombinedOutput(); err != nil {
		t.Fatalf("repeat migration: %v %s", err, out)
	}
	tenant, ticket := uuid.New().String(), uuid.New().String()
	db.exec(t, "INSERT INTO app.ticket VALUES ($1,$2)", tenant, ticket)
	const insert = `INSERT INTO app.attachment_upload
 (tenant_id,ticket_id,upload_id,created_by,object_key,expected_size,expected_sha256,display_name,created_at,expires_at)
 VALUES ($1,$2,gen_random_uuid(),gen_random_uuid(),'fixture',1,decode(repeat('00',32),'hex'),'file',
 now()-interval '2 hours',now()-interval '1 hour')`
	reject(t, db.admin, pgerrcode.ForeignKeyViolation, insert, uuid.New().String(), ticket)
	db.exec(t, insert, tenant, ticket)
	reject(t, db.admin, pgerrcode.UniqueViolation, insert, tenant, ticket)
	for _, role := range []string{"attachments_app", "attachments_worker"} {
		conn := connect(t, db.cluster.DSN(role))
		reject(t, conn, pgerrcode.InsufficientPrivilege, "CREATE TABLE app.forbidden (id integer)")
		reject(t, conn, pgerrcode.InsufficientPrivilege, "UPDATE app.attachment_upload SET object_key='changed'")
	}
	worker := connect(t, db.cluster.DSN("attachments_worker"))
	reject(t, worker, pgerrcode.InsufficientPrivilege, "SELECT response FROM app.request_receipt")
	reject(t, worker, pgerrcode.InsufficientPrivilege, "UPDATE app.attachment_upload SET expected_size=2")
	reject(t, worker, pgerrcode.CheckViolation, "UPDATE app.attachment_upload SET state='verified'")
	ctx := t.Context()
	tx, err := worker.Begin(ctx)
	check(t, err)
	count, err := cleanup.Expire(ctx, tx, 1)
	check(t, err)
	var expired bool
	check(t, tx.QueryRow(ctx, `SELECT state='expired' AND next_cleanup_at<=clock_timestamp() FROM app.attachment_upload WHERE object_key='fixture'`).Scan(&expired))
	if count.Expired != 1 || !expired {
		t.Fatal("wrong expiry target")
	}
	check(t, postgres.Rollback(ctx, tx))
	reject(t, db.admin, pgerrcode.CheckViolation, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=created_at`)
	reject(t, worker, pgerrcode.CheckViolation, "UPDATE app.attachment_upload SET next_cleanup_at=now()")
	db.exec(t, "UPDATE app.attachment_upload SET expires_at=now()+interval '1 hour'")
	reject(t, worker, pgerrcode.CheckViolation, "UPDATE app.attachment_upload SET state='expired'")
	db.exec(t, "UPDATE app.attachment_upload SET state='verified'")
	reject(t, db.admin, pgerrcode.CheckViolation, "UPDATE app.attachment_upload SET state='open'")
	db.exec(t, `UPDATE app.attachment_upload SET state='confirmed',confirmed_at=created_at`)
	reject(t, worker, pgerrcode.CheckViolation, `UPDATE app.attachment_upload SET state='expired'`)
}
