package notes

import (
	"context"
	"errors"
	"testing"
)

func TestReplayDecisionAfterWorkDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	for err, want := range map[error]string{
		ErrPayloadMismatch:       "conflict",
		ErrVersionConflict:       "conflict",
		ErrOutcomeUnknown:        "outcome_unknown",
		ErrPermission:            "forbidden",
		ErrNotFound:              "not_found",
		context.DeadlineExceeded: "timeout",
	} {
		if got := mapNoteError(ctx, err); !errors.Is(got.Err, err) || got.Outcome != want {
			t.Errorf("%v after deadline = %+v, want %s", err, got, want)
		}
	}
}
