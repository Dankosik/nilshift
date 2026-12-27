//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

func TestCleanupAccess(t *testing.T) {
	db := newDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "attachments", db.cluster.Config("attachments_worker"))
	check(t, err)
	defer pool.Close()
	checkAccess := func() error {
		return cleanup.CheckAccess(ctx, pool)
	}
	check(t, checkAccess())
	for _, permission := range []string{"SELECT (next_cleanup_at) ON app.attachment_upload", "UPDATE (state) ON app.attachment_upload", "UPDATE (next_cleanup_at) ON app.attachment_upload"} {
		db.exec(t, "REVOKE "+permission+" FROM attachments_worker")
		if err := checkAccess(); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("missing %s: %v", permission, err)
		}
		db.exec(t, "GRANT "+permission+" TO attachments_worker")
	}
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
