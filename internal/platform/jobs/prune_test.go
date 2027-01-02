package jobs_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

func TestPruneCommandRefusesInvalidOperationBeforePool(t *testing.T) {
	c := jobs.PruneCommand{Owner: "warehouse", Scope: jobs.CompletedScope{Queue: "work", Kind: "check"}}
	path := filepath.Join(t.TempDir(), "prune.yaml")
	for _, args := range [][]string{nil, {"-f", path}, {"delete", "-f", path}, {"execute", "-f", path, "all"}} {
		if err := c.Run(t.Context(), args); !errors.Is(err, jobs.ErrPruneConfig) {
			t.Fatalf("invalid args %v returned %v, want ErrPruneConfig", args, err)
		}
	}
	for _, bad := range []jobs.PruneCommand{
		{Owner: "", Scope: c.Scope},
		{Owner: " warehouse ", Scope: c.Scope},
		{Owner: "warehouse", Scope: jobs.CompletedScope{Queue: "", Kind: "check"}},
		{Owner: "warehouse", Scope: jobs.CompletedScope{Queue: "work", Kind: " "}},
	} {
		if err := bad.Run(t.Context(), []string{"preview", "-f", path}); !errors.Is(err, jobs.ErrPruneConfig) {
			t.Errorf("invalid command %+v: got %v, want ErrPruneConfig", bad, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Run(ctx, []string{"preview", "-f", path}); !errors.Is(err, context.Canceled) || errors.Is(err, jobs.ErrPruneConfig) {
		t.Errorf("canceled load reported %v", err)
	}
	for _, tc := range []struct {
		mode string
		data string
		want error
	}{
		{"preview", "TimeoutMillis: 1000\nApprovedFinalizationCutoff: '2000-01-01T00:00:00Z'\n", postgres.ErrConfig},
		{"execute", "TimeoutMillis: 1000\nApprovedFinalizationCutoff: '2000-01-01T00:00:00Z'\n", jobs.ErrPruneConfig},
		{"execute", "TimeoutMillis: 1000\nApprovedFinalizationCutoff: '2000-01-01T00:00:00Z'\nBatchSize: 10001\n", jobs.ErrPruneConfig},
		{"preview", "TimeoutMillis: 1000\nApprovedFinalizationCutoff: '9999-01-01T00:00:00Z'\n", jobs.ErrPruneConfig},
		{"preview", "TimeoutMillis: 0\nApprovedFinalizationCutoff: '2000-01-01T00:00:00Z'\n", jobs.ErrPruneConfig},
		{"preview", "TimeoutMillis: 1000\nApprovedFinalizationCutoff: '0001-01-01T00:00:00Z'\n", jobs.ErrPruneConfig},
		{"preview", "TimeoutMillis: 1000\nApprovedFinalizationCutoff: 'not-a-timestamp'\n", jobs.ErrPruneConfig},
	} {
		if err := os.WriteFile(path, []byte(tc.data), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := c.Run(t.Context(), []string{tc.mode, "-f", path}); !errors.Is(err, tc.want) {
			t.Errorf("%s (%q): got %v, want %v", tc.mode, tc.data, err, tc.want)
		}
	}
}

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
	canceled, stopCanceled := context.WithTimeout(t.Context(), time.Second)
	stopCanceled()
	if n, err := jobs.PruneCompleted(canceled, pool, scope, cutoff, 0); !errors.Is(err, jobs.ErrPruneConfig) || n != 0 {
		t.Fatalf("invalid batch size with canceled context = %d, %v, want ErrPruneConfig", n, err)
	}
	if got, err := jobs.PreviewCompleted(canceled, pool, scope, cutoff); !errors.Is(err, context.Canceled) || got != (jobs.PrunePreview{}) {
		t.Fatalf("PreviewCompleted(canceled) = %+v, %v, want context.Canceled", got, err)
	}
	if n, err := jobs.PruneCompleted(canceled, pool, scope, cutoff, 1); !errors.Is(err, context.Canceled) || n != 0 {
		t.Fatalf("PruneCompleted(canceled) = %d, %v, want context.Canceled", n, err)
	}
}
