//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/files/filecleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/integration/attachments/internal/cleanup"
)

func testCleanupAccess(t *testing.T, db database) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "attachments", db.cluster.Config("attachments_worker"))
	check(t, err)
	defer pool.Close()
	checkAccess := func() error {
		return cleanup.CheckAccess(ctx, pool)
	}
	check(t, checkAccess())
	assemble, err := cleanup.Prepare(ctx, filecleanup.Config{HistoryVerified: true}, nil)
	check(t, err)
	registry, err := assemble(ctx, pool, nil)
	check(t, err)
	admitted := errors.New("reached intake")
	runner := jobs.Runner{BeforeIntake: func(context.Context, func(context.Context) bool) error { return admitted }}
	permissions := []string{
		"SELECT (next_cleanup_at) ON app.attachment_upload",
		"UPDATE (state) ON app.attachment_upload",
		"UPDATE (next_cleanup_at) ON app.attachment_upload",
		"SELECT ON app.file_cleanup",
		"UPDATE (next_cleanup_at) ON app.file_cleanup",
	}
	t.Cleanup(func() {
		for _, permission := range permissions {
			db.cleanupExec(t, "GRANT "+permission+" TO attachments_worker")
		}
		db.cleanupExec(t, "REVOKE UPDATE (object_key) ON app.file_cleanup FROM attachments_worker")
		db.cleanupExec(t, "REVOKE UPDATE (object_key) ON app.attachment_upload FROM attachments_worker")
	})
	for _, permission := range permissions {
		db.exec(t, "REVOKE "+permission+" FROM attachments_worker")
		if err := runner.Run(ctx, pool, registry); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("missing %s: %v", permission, err)
		}
		db.exec(t, "GRANT "+permission+" TO attachments_worker")
	}
	if err := runner.Run(ctx, pool, registry); !errors.Is(err, admitted) {
		t.Fatalf("restored cleanup access: %v", err)
	}
	db.exec(t, "GRANT UPDATE (object_key) ON app.file_cleanup TO attachments_worker")
	if err := runner.Run(ctx, pool, registry); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("unexpected view authority: %v", err)
	}
	db.exec(t, "REVOKE UPDATE (object_key) ON app.file_cleanup FROM attachments_worker")
	db.exec(t, "GRANT UPDATE (object_key) ON app.attachment_upload TO attachments_worker")
	if err := checkAccess(); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("unexpected authority: %v", err)
	}
	if out, err := db.cluster.Migration(t, "..", "attachments").CombinedOutput(); err == nil || string(out) != "migration_postconditions check=Base.VerifySQL cause=\"expected true\"\n" {
		t.Fatalf("migrator check for excess cleanup privileges: %v %q", err, out)
	}
	db.exec(t, "REVOKE UPDATE (object_key) ON app.attachment_upload FROM attachments_worker")
	check(t, checkAccess())
}

func testCleanupBindings(t *testing.T, first database) {
	first.reset(t)
	check(t, first.admin.Close(t.Context()))
	operator := database{first.cluster, connect(t, first.cluster.AdminDSN("postgres"))}
	operator.exec(t, "CREATE DATABASE attachments2 TEMPLATE attachments")
	operator.exec(t, "GRANT CONNECT ON DATABASE attachments2 TO attachments_worker")
	operator.exec(t, "ALTER ROLE attachments_worker IN DATABASE attachments2 SET search_path = app, pg_temp")
	t.Cleanup(func() { operator.cleanupExec(t, "DROP DATABASE IF EXISTS attachments2 WITH (FORCE)") })
	first = database{first.cluster, connect(t, first.cluster.AdminDSN("attachments"))}
	second := database{first.cluster, connect(t, first.cluster.AdminDSN("attachments2"))}
	object{key: "attachments/first", body: "abc"}.seed(t, first, "open", true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a, err := postgres.NewWorkerPool(ctx, "attachments", first.cluster.Config("attachments_worker"))
	check(t, err)
	defer a.Close()
	secondCfg, err := pgxpool.ParseConfig(first.cluster.DSN("attachments_worker"))
	check(t, err)
	secondCfg.ConnConfig.Database = "attachments2"
	b, err := pgxpool.NewWithConfig(ctx, secondCfg)
	check(t, err)
	defer b.Close()
	worker, err := cleanup.Open(nil, filecleanup.Config{HistoryVerified: true})
	check(t, err)
	previewA, err := worker.Bind(ctx, a)
	check(t, err)
	second.exec(t, "REVOKE SELECT ON app.file_cleanup FROM attachments_worker")
	denied, err := worker.Bind(ctx, b)
	second.exec(t, "GRANT SELECT ON app.file_cleanup TO attachments_worker")
	if denied != nil || !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("missing view grant: batch=%t err=%v", denied != nil, err)
	}
	if report, err := previewA(ctx, 1); err != nil || report.Candidates != 1 {
		t.Fatalf("first binding after failed bind: %+v %v", report, err)
	}
	previewB, err := worker.Bind(ctx, b)
	check(t, err)
	if report, err := previewA(ctx, 1); err != nil || report.Candidates != 1 {
		t.Fatalf("first binding after second bind: %+v %v", report, err)
	}
	if report, err := previewB(ctx, 1); err != nil || report.Candidates != 0 {
		t.Fatalf("second binding: %+v %v", report, err)
	}
}

func testCleanupPreviewReadOnly(t *testing.T, db database) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	due := object{key: "attachments/preview", body: "abc"}
	due.seed(t, db, "verified", true)
	pool, err := postgres.NewWorkerPool(ctx, "attachments", db.cluster.Config("attachments_worker"))
	check(t, err)
	defer pool.Close()
	preview, err := filecleanup.Open(nil, filecleanup.Config{HistoryVerified: true}, filecleanup.Policy{
		CheckAccess: cleanup.CheckAccess,
		PreviewSQL:  "UPDATE app.attachment_upload SET state='expired' RETURNING 1",
	})
	check(t, err)
	runBatch, err := preview.Bind(ctx, pool)
	check(t, err)
	if _, err := runBatch(ctx, 1); err == nil {
		t.Fatal("preview was allowed to expire a file")
	}
	var state string
	check(t, db.admin.QueryRow(ctx, "SELECT state FROM app.attachment_upload WHERE object_key=$1", due.key).Scan(&state))
	if state != "verified" {
		t.Fatalf("preview changed state to %q", state)
	}
}
