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
	cutoff := time.Now().Add(-time.Hour)
	unbounded := context.WithoutCancel(ctx)
	for _, tc := range []struct {
		ctx    context.Context
		pool   *pgxpool.Pool
		scope  jobs.CompletedScope
		cutoff time.Time
	}{
		{unbounded, pool, scope, cutoff},
		{ctx, nil, scope, cutoff},
		{ctx, pool, jobs.CompletedScope{Kind: "check"}, cutoff},
		{ctx, pool, jobs.CompletedScope{Queue: "default", Kind: " "}, cutoff},
		{ctx, pool, scope, time.Time{}},
		{ctx, pool, scope, time.Now().Add(time.Hour)},
	} {
		if got, err := jobs.PreviewCompleted(tc.ctx, tc.pool, tc.scope, tc.cutoff); !errors.Is(err, jobs.ErrPruneConfig) || got != (jobs.PrunePreview{}) {
			t.Fatalf("invalid preview = %+v, %v", got, err)
		}
		if n, err := jobs.PruneCompleted(tc.ctx, tc.pool, tc.scope, tc.cutoff, 1); !errors.Is(err, jobs.ErrPruneConfig) || n != 0 {
			t.Fatalf("invalid prune = %d, %v", n, err)
		}
	}
	for _, size := range []int{-1, 0, 10001} {
		if n, err := jobs.PruneCompleted(ctx, pool, scope, cutoff, size); !errors.Is(err, jobs.ErrPruneConfig) || n != 0 {
			t.Fatalf("batch size %d = %d, %v", size, n, err)
		}
	}
}
