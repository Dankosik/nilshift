package enqueue_test

import (
	"errors"
	"strings"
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

func TestGuardAttemptValidationAndSQL(t *testing.T) {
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

	sql := strings.Join(strings.Fields(enqueue.AttemptGuardSQL), " ")
	for _, want := range []string{
		"pg_trigger",
		"tgrelid='app.river_job'::regclass",
		"tgname='" + enqueue.AttemptGuardTrigger + "'",
		"tgenabled IN ('O','A')",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("AttemptGuardSQL missing %q: %s", want, sql)
		}
	}
	if enqueue.AttemptGuardKey != "nilshift_attempt" || enqueue.AttemptGuardTrigger != "job_attempt_guard" {
		t.Fatalf("unexpected guard constants key=%q trigger=%q", enqueue.AttemptGuardKey, enqueue.AttemptGuardTrigger)
	}
}
