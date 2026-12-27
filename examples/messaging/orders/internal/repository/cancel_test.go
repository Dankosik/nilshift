package repository

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"testing"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func TestCancelOperationOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"unknown", ErrUnknown, string(idempotency.OutcomeUnknown)},
		{"unknown_before_mismatch", errors.Join(ErrUnknown, idempotency.ErrMismatch), string(idempotency.OutcomeUnknown)},
		{"commit_unknown_with_deadline", errors.Join(ErrUnknown, postgres.ErrCommitUnknown, context.DeadlineExceeded), string(idempotency.OutcomeUnknown)},
		{"unresolved", idempotency.ErrUnresolved, string(idempotency.OutcomeUnknown)},
		{"mismatch", idempotency.ErrMismatch, string(idempotency.OutcomeMismatch)},
		{"forbidden", ErrForbidden, string(idempotency.OutcomeDenied)},
		{"commit_aborted_wrapped_unavailable", errors.Join(ErrUnavailable, postgres.ErrCommitAborted), string(idempotency.OutcomeAborted)},
		{"commit_aborted_with_deadline", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), string(idempotency.OutcomeAborted)},
		{"commit_aborted_with_canceled", errors.Join(postgres.ErrCommitAborted, context.Canceled), string(idempotency.OutcomeAborted)},
		{"deadline", context.DeadlineExceeded, "timeout"},
		{"canceled", context.Canceled, "canceled"},
		{"unavailable", ErrUnavailable, "unavailable"},
		{"not_found", ErrNotFound, "failed"},
		{"expired", ErrExpired, "failed"},
		{"version_conflict", ErrVersionConflict, "failed"},
		{"invalid_input", ErrInvalidInput, "failed"},
		{"invariant", ErrInvariant, "failed"},
		{"other", errors.New("other"), "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			defer slog.SetDefault(slog.Default())
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			got, outcome, err := command.Observe(t.Context(), idempotency.Scope{Operation: CancelOperation}, cancelObservation, func(context.Context) (int, idempotency.Outcome, error) { return 9, idempotency.OutcomeCreated, tc.err })
			var record struct {
				Outcome string `json:"op_outcome"`
			}
			if got != 0 || outcome != "" || !errors.Is(err, tc.err) || json.Unmarshal(logs.Bytes(), &record) != nil || record.Outcome != tc.want {
				t.Fatalf("cancel returned %d %q %v, logged %s, want %q", got, outcome, err, &logs, tc.want)
			}
		})
	}
}
