package command

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

type JSON[I, T any] struct {
	Operation                     string
	Format                        idempotency.JSON[I, T]
	Equal                         func(I, I) bool
	Denied, TimedOut, Unavailable error
	LogMessage                    string
}

func EqualValues[I comparable](a, b I) bool { return a == b }

func (j JSON[I, T]) Validate() error {
	if !idempotency.ValidOperation(j.Operation) || j.Equal == nil {
		return ErrInvalid
	}
	return j.Format.Validate()
}

func (j JSON[I, T]) Run(ctx context.Context, db postgres.Operation, scope idempotency.Scope, intent I,
	plan func(context.Context, pgx.Tx) (T, error),
	apply func(context.Context, pgx.Tx, T) error,
	verifyReplay func(context.Context, idempotency.RowQuerier, I, T) error,
) (T, idempotency.Outcome, error) {
	if scope.Operation != "" && scope.Operation != j.Operation {
		var zero T
		return zero, "", ErrInvalid
	}
	scope.Operation = j.Operation
	return Run(ctx, db, Op[T]{
		Scope:       scope,
		Observation: Observation{Denied: []error{j.Denied}, LogMessage: j.LogMessage, TimedOut: j.TimedOut, Unavailable: j.Unavailable},
		CheckBeforeLookup: func() error {
			if plan == nil || verifyReplay == nil || !strict.ValidUUID(scope.Key) || !strict.ValidUUID(scope.PrincipalID) || !strict.ValidUUID(scope.TenantID) {
				return ErrInvalid
			}
			return j.Validate()
		},
		PrepareCandidateTx: func(ctx context.Context, tx pgx.Tx) (T, idempotency.Receipt, error) {
			value, err := plan(ctx, tx)
			if err != nil {
				return value, idempotency.Receipt{}, err
			}
			receipt, err := j.Format.Encode(intent, value)
			return value, receipt, err
		},
		ApplyWinnerTx: apply,
		Replay: func(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (T, error) {
			var zero T
			response, err := j.Format.DecodeResponse(saved)
			if err != nil {
				return zero, err
			}
			original, err := j.Format.DecodeIntent(saved)
			if err != nil {
				return zero, err
			}
			if err := verifyReplay(ctx, q, original, response); err != nil {
				return zero, err
			}
			if !j.Equal(original, intent) {
				return zero, idempotency.ErrMismatch
			}
			return response, nil
		},
	})
}
