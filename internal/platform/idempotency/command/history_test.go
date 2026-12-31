package command_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func TestRunHistoryRequiresScopeAndDecision(t *testing.T) {
	h := command.History[int]{
		Scope: idempotency.Scope{TenantID: "office", PrincipalID: "provider|user", Operation: "notes.edit", Key: "draft-7"},
		DecideTx: func(context.Context, pgx.Tx) (int, postgres.Decision, error) {
			return 7, postgres.CommitChanges, nil
		},
	}
	for _, field := range []string{"tenant", "principal", "operation", "key", "decision", "pool"} {
		t.Run(field, func(t *testing.T) {
			attempt, want := h, command.ErrInvalid
			switch field {
			case "tenant":
				attempt.Scope.TenantID = ""
			case "principal":
				attempt.Scope.PrincipalID = ""
			case "operation":
				attempt.Scope.Operation = "not an operation"
			case "key":
				attempt.Scope.Key = ""
			case "decision":
				attempt.DecideTx = nil
			case "pool":
				want = postgres.ErrTarget
			}
			value, outcome, err := command.RunHistory(t.Context(), postgres.Operation{}, attempt)
			if !errors.Is(err, want) || value != 0 || outcome != "" {
				t.Fatalf("history returned %d %q %v, want only %v", value, outcome, err, want)
			}
		})
	}
}
