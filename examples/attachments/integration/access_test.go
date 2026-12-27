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
	"example.com/backend/internal/platform/versionsweep"
)

func TestCleanupAccess(t *testing.T) {
	db := newDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "attachments", db.cluster.Config("attachments_worker"))
	check(t, err)
	defer pool.Close()
	checkAccess := func() error {
		if err := cleanup.CheckAccess(ctx, pool); err != nil {
			return err
		}
		return versionsweep.Attachments.CheckAccess(ctx, pool)
	}
	check(t, checkAccess())
	for _, permission := range []string{"SELECT (version_id) ON app.attachment_upload", "UPDATE (state) ON app.attachment_upload", "UPDATE (completed_at) ON app.attachment_scan"} {
		db.exec(t, "REVOKE "+permission+" FROM attachments_worker")
		if err := checkAccess(); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("missing %s: %v", permission, err)
		}
		db.exec(t, "GRANT "+permission+" TO attachments_worker")
	}
	db.exec(t, "GRANT UPDATE (singleton) ON app.attachment_scan TO attachments_worker")
	if err := checkAccess(); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("unexpected authority: %v", err)
	}
	if out, err := db.cluster.Migration(t, "..", "attachments").CombinedOutput(); err == nil || string(out) != "migration_postconditions check=SchemaVerifySQL[1] cause=\"expected true\"\n" {
		t.Fatalf("migrator check for excess cursor privileges: %v %q", err, out)
	}
	db.exec(t, "REVOKE UPDATE (singleton) ON app.attachment_scan FROM attachments_worker")
	check(t, checkAccess())
}
