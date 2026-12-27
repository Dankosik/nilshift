//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/versionsweep"
	"example.com/backend/tests/fixtures/seaweed"
)

func TestSweepCancellation(t *testing.T) {
	db := newDatabase(t)
	bucket := seaweed.Start(t)
	cfg := cleanupConfig(t, db, bucket)
	cfg.DeleteVersions = true
	accepted := uploadObject(t, bucket, "attachments/pinned")
	accepted.seed(t, db, "confirmed", false)
	extra := uploadObject(t, bucket, accepted.key)

	t.Run("first page budget", func(t *testing.T) {
		proxy := bucket.Proxy(t, nil)
		cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
		w := openCleanup(t, cfg)
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		report, err := w.Run(ctx, 2)
		if !errors.Is(err, context.DeadlineExceeded) || report.Pages != 0 || proxy.Requests.Load() != 0 {
			t.Fatal("started a page without time to save its position")
		}
	})

	for _, method := range []string{http.MethodHead, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			proxy := bucket.Proxy(t, func(res *http.Response) error {
				if res.Request.Method == method {
					cancel()
					<-res.Request.Context().Done()
					return res.Request.Context().Err()
				}
				return nil
			})
			cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
			report, err := openCleanup(t, cfg).Run(ctx, 2)
			if report.Deleted != 0 || report.Pages != 0 || report.Complete {
				t.Fatal("cancelled page advanced the cursor")
			}
			if method == http.MethodHead {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("HEAD should be interrupted: %v", err)
				}
				extra.expect(t, bucket, true)
			} else {
				if !errors.Is(err, versionsweep.ErrDeleteUnknown) || errors.Is(err, context.Canceled) {
					t.Fatalf("DELETE outcome must be unknown: %v", err)
				}
				extra.expect(t, bucket, false)
			}
			accepted.expect(t, bucket, true)
		})
	}
	report, err := openCleanup(t, cleanupConfig(t, db, bucket)).Run(t.Context(), 2)
	check(t, err)
	if !report.Complete || len(report.Candidates) != 0 || report.Discrepancies != 0 {
		t.Fatal("restart failed to reconcile cancelled deletion")
	}
}
