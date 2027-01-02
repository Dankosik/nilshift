package filecleanup

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestBoundWorkerRejectsNonPositiveLimit(t *testing.T) {
	t.Parallel()
	w := &boundWorker{
		pool:   postgrestest.UnreachablePool(t),
		policy: Policy{PreviewSQL: "SELECT 0"},
	}
	for _, limit := range []int{0, -1} {
		if _, err := w.runBatch(t.Context(), limit); !errors.Is(err, jobs.ErrConfig) {
			t.Fatalf("batch(limit=%d) = %v, want ErrConfig", limit, err)
		}
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.runBatch(canceled, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("batch(canceled, limit=1) = %v, want context.Canceled", err)
	}
}

func TestDeleteOutcomePrecedence(t *testing.T) {
	t.Parallel()
	var deniedThenUnknown deleteOutcome
	deniedThenUnknown.record(fmt.Errorf("s3 delete: %w", fs.ErrPermission))
	if !errors.Is(deniedThenUnknown.err, ErrDeleteDenied) {
		t.Fatalf("denied = %v, want ErrDeleteDenied", deniedThenUnknown.err)
	}
	if got := deniedThenUnknown.abort(context.Canceled); !errors.Is(got, context.Canceled) {
		t.Fatalf("abort after denial = %v, want context.Canceled", got)
	}
	deniedThenUnknown.record(errors.New("lost reply"))
	if !errors.Is(deniedThenUnknown.err, ErrDeleteUnknown) {
		t.Fatalf("escalated = %v, want ErrDeleteUnknown", deniedThenUnknown.err)
	}

	var unknownThenDenied deleteOutcome
	unknownThenDenied.record(context.Canceled)
	unknownThenDenied.record(fs.ErrPermission)
	if !errors.Is(unknownThenDenied.err, ErrDeleteUnknown) {
		t.Fatalf("downgraded = %v, want ErrDeleteUnknown", unknownThenDenied.err)
	}
	if got := unknownThenDenied.abort(context.Canceled); !errors.Is(got, ErrDeleteUnknown) {
		t.Fatalf("abort after unknown = %v, want ErrDeleteUnknown", got)
	}

	var clean deleteOutcome
	if got := clean.abort(errDatabase); !errors.Is(got, errDatabase) {
		t.Fatalf("abort when clean = %v, want errDatabase", got)
	}
}

func TestDatabaseFailureClassification(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want error
	}{
		{"commit unknown", t.Context(), fmt.Errorf("tx: %w", postgres.ErrCommitUnknown), postgres.ErrCommitUnknown},
		{"commit unknown with canceled context", canceled, postgres.ErrCommitUnknown, postgres.ErrCommitUnknown},
		{"pure context canceled", canceled, context.Canceled, context.Canceled},
		{"non-context error with canceled context", canceled, errors.New("connection reset"), errDatabase},
		{"other database error", t.Context(), errors.New("deadlock"), errDatabase},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := databaseFailure(tc.ctx, tc.err); !errors.Is(got, tc.want) {
				t.Fatalf("databaseFailure = %v, want %v", got, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		err  error
		want string
	}{
		{errDatabase, "attachment_database_failure"},
		{errTimeout, "attachment_cleanup_timeout"},
	} {
		reason, ok := errors.AsType[jobs.ReasonError](tc.err)
		if !ok || reason.JobReason() != tc.want || tc.err.Error() != tc.want {
			t.Fatalf("invalid internal reason %q: ok=%v err=%q", tc.want, ok, tc.err)
		}
	}
}

func TestLogCleanupAttempt(t *testing.T) {
	previewWorker := &boundWorker{}
	logs := oteltest.CaptureLogs(t)
	previewWorker.logAttempt(t.Context(), 7, 1, runResult{report: Report{Candidates: 3}}, nil)
	previewLog := logs.String()
	for _, want := range []string{`"msg":"attachment cleanup"`, `"job_id":7`, `"attempt":1`, `"outcome":"ok"`, `"deleting":false`, `"candidates":3`} {
		if !strings.Contains(previewLog, want) {
			t.Fatalf("preview log missing %s: %s", want, previewLog)
		}
	}
	if strings.Contains(previewLog, "oldest_due_seconds") {
		t.Fatalf("preview log included unmeasured oldest_due_seconds: %s", previewLog)
	}

	deleteWorker := &boundWorker{store: &s3store.Store{}}
	deleteLogs := oteltest.CaptureLogs(t)
	deleteWorker.logAttempt(t.Context(), 9, 2, runResult{
		report:         Report{Expiry: Expiry{Expired: 4, OldestDueSeconds: 12.5}, Candidates: 2, Deleted: 1},
		measuredExpiry: true,
	}, errTimeout)
	deleteOut := deleteLogs.String()
	for _, want := range []string{
		`"job_id":9`,
		`"attempt":2`,
		`"outcome":"attachment_cleanup_timeout"`,
		`"deleting":true`,
		`"expired":4`,
		`"candidates":2`,
		`"deleted":1`,
		`"oldest_due_seconds":12.5`,
	} {
		if !strings.Contains(deleteOut, want) {
			t.Fatalf("delete log missing %s: %s", want, deleteOut)
		}
	}
}
