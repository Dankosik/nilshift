package invitations

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
)

func TestReplayDecisionAfterWorkDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	for err, want := range map[error]string{
		idempotency.ErrMismatch:   "mismatch",
		idempotency.ErrUnresolved: "outcome_unknown",
		command.ErrDenied:         "denied",
		context.DeadlineExceeded:  "timeout",
	} {
		if got := databaseError(ctx, err); !errors.Is(got.Err, err) || got.Outcome != want {
			t.Errorf("%v after deadline = %+v, want %s", err, got, want)
		}
	}
}
