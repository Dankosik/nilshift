package command

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

// History configures a business-history idempotent command executed by RunHistory
// when the product's own records prove the original intent and winning decision
// without app.request_receipt.
type History[T any] struct {
	// Scope identifies the tenant, principal, operation, and key for correlation and metrics.
	Scope idempotency.Scope
	// Observation configures outcome logging and domain error classification.
	Observation Observation
	// Lookup optionally checks product history on a non-transactional connection
	// before opening a write transaction.
	Lookup func(context.Context, *pgx.Conn) (T, bool, error)
	// DecideTx checks access, compares intent against product history, and either
	// writes new state (returning postgres.CommitChanges) or returns an existing
	// decision (returning postgres.ReturnExisting). Wrap mandatory effect errors
	// with Required.
	DecideTx func(context.Context, pgx.Tx) (T, postgres.Decision, error)
}

// RunHistory runs a business-history idempotent write under db's write budget.
// Unlike Run and JSON, RunHistory does not touch app.request_receipt; Scope
// fields only need to be non-empty (with a valid Operation name). It returns
// OutcomeCreated when DecideTx chooses postgres.CommitChanges, OutcomeReplayed
// on Lookup hit or postgres.ReturnExisting, and records OutcomeAborted when a
// Required effect fails.
func RunHistory[T any](parent context.Context, db postgres.Operation, h History[T]) (T, idempotency.Outcome, error) {
	ctx, cancel := db.OperationContext(parent)
	defer cancel()
	return Observe(ctx, h.Scope, h.Observation, func(ctx context.Context) (T, idempotency.Outcome, error) {
		var zero T
		if !h.valid() {
			return zero, "", ErrInvalid
		}

		var decision postgres.Decision
		var effectFailed bool
		decide := func(ctx context.Context, tx pgx.Tx) (T, postgres.Decision, error) {
			result, chosen, err := h.DecideTx(ctx, tx)
			decision = chosen
			effectFailed = errors.Is(err, ErrEffectFailed)
			return result, chosen, err
		}

		value, err := db.Write(ctx, h.Lookup, decide)
		if err != nil {
			if effectFailed {
				return zero, idempotency.OutcomeAborted, err
			}
			return zero, "", err
		}
		if decision == postgres.CommitChanges {
			return value, idempotency.OutcomeCreated, nil
		}
		return value, idempotency.OutcomeReplayed, nil
	})
}

func (h History[T]) valid() bool {
	return h.DecideTx != nil &&
		h.Scope.TenantID != "" &&
		h.Scope.PrincipalID != "" &&
		h.Scope.Key != "" &&
		idempotency.ValidOperation(h.Scope.Operation)
}
