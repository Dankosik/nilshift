package pgapi_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
)

func TestFailureClassification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		err       error
		wantPhase string
		wantCause string
	}{
		{"shutdown_drain_timeout", web.ErrDrainTimeout, "shutdown", "http_drain_timeout"},
		{"shutdown_drain_precedence", errors.Join(web.ErrServe, web.ErrDrainTimeout, proc.ErrCleanupTimeout), "shutdown", "http_drain_timeout"},
		{"serve_error", web.ErrServe, "serve", "serve_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			phase, cause := pgapi.Failure(tc.err)
			if phase != tc.wantPhase || cause != tc.wantCause {
				t.Fatalf("Failure(%v) = (%q, %q), want (%q, %q)", tc.err, phase, cause, tc.wantPhase, tc.wantCause)
			}
		})
	}
}
