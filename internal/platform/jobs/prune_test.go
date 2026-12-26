package jobs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
)

func TestPruneCompletedRequiresExplicitScopeAndBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	pool := new(pgxpool.Pool)
	scope := jobs.CompletedScope{Queue: "default", Kind: "check"}
	options := jobs.PruneOptions{Mode: jobs.PruneExecute, ApprovedBefore: time.Now().Add(-time.Hour), BatchSize: 1}
	off, err := jobs.PruneCompleted(ctx, pool, scope, jobs.PruneOptions{})
	if err != nil || off.Mode != jobs.PruneOff || off.Outcome != "skipped" || off.DeletedCount != nil || off.LastSuccessAt != nil {
		t.Fatalf("off = %+v, %v", off, err)
	}
	reject := func(ctx context.Context, scope jobs.CompletedScope, opts jobs.PruneOptions) {
		t.Helper()
		result, err := jobs.PruneCompleted(ctx, pool, scope, opts)
		if !errors.Is(err, jobs.ErrPruneConfig) || result.Outcome != "error" || result.DeletedCount != nil || result.LastSuccessAt != nil {
			t.Fatalf("invalid request = %+v, %v", result, err)
		}
	}
	reject(context.WithoutCancel(ctx), scope, options)
	reject(ctx, jobs.CompletedScope{Kind: "check"}, options)
	reject(ctx, jobs.CompletedScope{Queue: "default"}, options)
	reject(ctx, jobs.CompletedScope{Queue: " ", Kind: "check"}, options)
	for _, batch := range []int{-1, 0, 10001} {
		bad := options
		bad.BatchSize = batch
		reject(ctx, scope, bad)
	}
	bad := options
	bad.ApprovedBefore = time.Time{}
	reject(ctx, scope, bad)
	bad.ApprovedBefore = time.Now().Add(time.Hour)
	reject(ctx, scope, bad)
	bad = options
	bad.Mode = "unsafe"
	reject(ctx, scope, bad)
}
