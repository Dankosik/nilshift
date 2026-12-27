//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/seaweed"
)

func TestCleanupCancellation(t *testing.T) {
	db := newDatabase(t)
	bucket := seaweed.Start(t)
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
	w := openCleanup(t, cfg)
	short, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if _, err := w.Run(short, 1); !errors.Is(err, context.DeadlineExceeded) || proxy.Requests.Load() != 0 {
		t.Fatalf("short budget: %v", err)
	}
	report, err := w.Run(ctx, 2)
	if report.Deleted != 0 || !errors.Is(err, cleanup.ErrDeleteUnknown) {
		t.Fatalf("cancelled DELETE: %+v %v", report, err)
	}
	due.expect(t, bucket, false)
	pgtest.AwaitSQL(t, db.admin, time.Second, time.Millisecond, "SELECT state='expired' AND next_cleanup_at>now() FROM app.attachment_upload WHERE object_key=$1", due.key)
}
