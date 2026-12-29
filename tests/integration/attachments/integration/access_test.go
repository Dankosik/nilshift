//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/filecleanup"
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
	check(t, preview.Bind(ctx, pool))
	if _, err := preview.Run(ctx, 1); err == nil {
		t.Fatal("preview was allowed to expire a file")
	}
	var state string
	check(t, db.admin.QueryRow(ctx, "SELECT state FROM app.attachment_upload WHERE object_key=$1", due.key).Scan(&state))
	if state != "verified" {
		t.Fatalf("preview changed state to %q", state)
	}
}
