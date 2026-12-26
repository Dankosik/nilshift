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
	options := jobs.PruneOptions{Mode: jobs.PruneExecute, ApprovedFinalizationCutoff: time.Now().Add(-time.Hour), BatchSize: 1}
	unbounded := context.WithoutCancel(ctx)
	off, err := jobs.PruneCompleted(unbounded, nil, jobs.CompletedScope{}, jobs.PruneOptions{})
	if err != nil || off.Mode != jobs.PruneOff || off.Outcome != "skipped" || off.DeletedCount != nil || off.LastSuccessAt != nil {
		t.Fatalf("off = %+v, %v", off, err)
	}
	reject := func(ctx context.Context, pool *pgxpool.Pool, scope jobs.CompletedScope, opts jobs.PruneOptions, reason string) {
		t.Helper()
		result, err := jobs.PruneCompleted(ctx, pool, scope, opts)
		if !errors.Is(err, jobs.ErrPruneConfig) || err.Error() != "job_prune_invalid: "+reason {
			t.Errorf("want prune config error for %q, got %v", reason, err)
		}
		if result.Outcome != "error" || result.EligibleCount != nil || result.OldestEligibleSeconds != nil ||
			result.NonCompletedCount != nil || result.NotDueCount != nil || result.DeletedCount != nil || result.LastSuccessAt != nil {
			t.Errorf("invalid request for %q = %+v", reason, result)
		}
	}
	bad := jobs.PruneOptions{Mode: "unsafe mode"}
	reject(unbounded, nil, jobs.CompletedScope{}, bad, "invalid mode")
	bad.Mode = jobs.PruneExecute
	reject(unbounded, nil, jobs.CompletedScope{}, bad, "deadline required")
	reject(ctx, nil, jobs.CompletedScope{}, bad, "pool required")
	reject(ctx, pool, jobs.CompletedScope{}, bad, "queue required")
	reject(ctx, pool, jobs.CompletedScope{Queue: "default"}, bad, "kind required")
	reject(ctx, pool, jobs.CompletedScope{Queue: " ", Kind: "check"}, options, "queue required")
	for _, batch := range []int{-1, 0, 10001} {
		bad.BatchSize = batch
		reject(ctx, pool, scope, bad, "batch size must be between 1 and 10000")
	}
	bad.BatchSize = 1
	reject(ctx, pool, scope, bad, "approved finalization cutoff required")
	bad.ApprovedFinalizationCutoff = time.Now().Add(time.Hour)
	reject(ctx, pool, scope, bad, "approved finalization cutoff must be in the past")
}
