package command

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

type History[T any] struct {
	Scope       idempotency.Scope
	Observation Observation
	Lookup      func(context.Context, *pgx.Conn) (T, bool, error)
	DecideTx    func(context.Context, pgx.Tx) (T, postgres.Decision, error)
}

func RunHistory[T any](parent context.Context, db postgres.Operation, h History[T]) (T, idempotency.Outcome, error) {
	ctx, cancel := db.OperationContext(parent)
	defer cancel()
	return Observe(ctx, h.Scope, h.Observation, func(ctx context.Context) (T, idempotency.Outcome, error) {
		var zero T
		if h.DecideTx == nil || h.Scope.TenantID == "" || h.Scope.PrincipalID == "" ||
			h.Scope.Key == "" || !idempotency.ValidOperation(h.Scope.Operation) {
			return zero, "", ErrInvalid
		}

		var decision postgres.Decision
		var effectFailed bool
		value, err := db.Write(ctx, h.Lookup, func(ctx context.Context, tx pgx.Tx) (T, postgres.Decision, error) {
			result, chosen, err := h.DecideTx(ctx, tx)
			decision = chosen
			effectFailed = errors.Is(err, ErrEffectFailed)
			return result, chosen, err
		})
		switch {
		case effectFailed:
			return zero, idempotency.OutcomeAborted, err
		case err != nil:
			return zero, "", err
		case decision == postgres.CommitChanges:
			return value, idempotency.OutcomeCreated, nil
		default:
			return value, idempotency.OutcomeReplayed, nil
		}
	})
}
