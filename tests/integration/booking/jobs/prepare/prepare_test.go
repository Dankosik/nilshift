package prepare

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestSourceAccessPreservesFailures(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	if err := CheckSourceAccess(t.Context(), pool); err == nil || errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("closed source pool returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := CheckSourceAccess(ctx, pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled source check returned %v", err)
	}
}
