package enqueue_test

import (
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
)

func TestCompletionRequiresWorkerContext(t *testing.T) {
	started := time.Now()
	job := &river.Job[river.JobArgs]{JobRow: &rivertype.JobRow{ID: 1, Attempt: 1, AttemptedAt: &started, State: rivertype.JobStateRunning}}
	if err := enqueue.CompleteTx(t.Context(), nil, job); !errors.Is(err, enqueue.ErrInactive) {
		t.Fatalf("completion outside a worker returned %v", err)
	}
}

func TestGuardAttemptValidation(t *testing.T) {
	started := time.Now()
	active := &rivertype.JobRow{ID: 1, Attempt: 2, AttemptedAt: &started, State: rivertype.JobStateRunning}

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"nil_job", enqueue.GuardAttempt(t.Context(), nil)},
		{"missing_attempted_at", enqueue.GuardAttempt(t.Context(), &rivertype.JobRow{ID: 1, Attempt: 1})},
		{"empty_key", enqueue.GuardAttemptForKey(t.Context(), active, "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, enqueue.ErrInactive) {
				t.Fatalf("got %v, want %v", tc.err, enqueue.ErrInactive)
			}
		})
	}

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"default_key_outside_worker", enqueue.GuardAttempt(t.Context(), active)},
		{"custom_key_outside_worker", enqueue.GuardAttemptForKey(t.Context(), active, "webhook_attempt")},
		{"reserved_river_key", enqueue.GuardAttemptForKey(t.Context(), active, "river:reserved")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err == nil || errors.Is(tc.err, enqueue.ErrInactive) {
				t.Fatalf("got %v, want non-nil river.MetadataSet error (not ErrInactive)", tc.err)
			}
		})
	}
}
