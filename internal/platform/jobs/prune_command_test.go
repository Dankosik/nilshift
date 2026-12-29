package jobs

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"example.com/backend/internal/platform/postgres"
)

func TestPruneReasonAndRedactedExecution(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"commit_unknown", postgres.ErrCommitUnknown, "job_prune_commit_unknown"},
		{"prune_config", ErrPruneConfig, "job_prune_invalid"},
		{"postgres_config", postgres.ErrConfig, "job_prune_invalid"},
		{"access", ErrAccess, "job_prune_access_denied"},
		{"deadline", context.DeadlineExceeded, "job_prune_interrupted"},
		{"canceled", context.Canceled, "job_prune_interrupted"},
		{"generic", errors.New("secret-db-detail"), "job_prune_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := pruneReason(tc.err); got != tc.want {
				t.Fatalf("pruneReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}

	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	const canary = "prune-secret-canary-98765"
	cmd := PruneCommand{Owner: "warehouse", Scope: CompletedScope{Queue: "work", Kind: "check"}}
	code := cmd.execute(t.Context(), []string{"preview", "-f", "/" + canary + "/missing.yaml"})
	if code != 1 {
		t.Fatalf("execute returned %d, want 1", code)
	}
	out := buf.String()
	if !strings.Contains(out, "reason=job_prune_invalid") || !strings.Contains(out, "cause=unreadable") || strings.Contains(out, canary) {
		t.Fatalf("unexpected execute log: %q", out)
	}
}
