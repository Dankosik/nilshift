package command

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

type JSON[I, T any] struct {
	Operation   string
	Format      idempotency.JSON[I, T]
	Equal       func(I, I) bool
	Observation Observation
}

func EqualValues[I comparable](a, b I) bool { return a == b }

func (j JSON[I, T]) Validate() error {
	if !idempotency.ValidOperation(j.Operation) || j.Equal == nil {
		return ErrInvalid
	}
	return j.Format.Validate()
}

func (j JSON[I, T]) Run(ctx context.Context, db postgres.Operation, scope idempotency.Scope, intent I,
	prepareCandidateTx func(context.Context, pgx.Tx) (T, error),
	applyWinnerTx func(context.Context, pgx.Tx, T) error,
	authorizeAndVerifyReplay func(ctx context.Context, q idempotency.RowQuerier, savedIntent I, savedResponse T) error,
) (T, idempotency.Outcome, error) {
	if scope.Operation != "" && scope.Operation != j.Operation {
		var zero T
		return zero, "", ErrInvalid
	}
	scope.Operation = j.Operation
	return Run(ctx, db, Op[T]{
		Scope:       scope,
		Observation: j.Observation,
		CheckBeforeLookup: func() error {
			if prepareCandidateTx == nil || authorizeAndVerifyReplay == nil || !strict.ValidUUID(scope.Key) || !strict.ValidUUID(scope.PrincipalID) || !strict.ValidUUID(scope.TenantID) {
				return ErrInvalid
			}
			return j.Validate()
		},
		PrepareCandidateTx: func(ctx context.Context, tx pgx.Tx) (T, idempotency.Receipt, error) {
			value, err := prepareCandidateTx(ctx, tx)
			if err != nil {
				return value, idempotency.Receipt{}, err
			}
			receipt, err := j.Format.Encode(intent, value)
			return value, receipt, err
		},
		ApplyWinnerTx: applyWinnerTx,
		Replay: func(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (T, error) {
			var zero T
			savedResponse, err := j.Format.DecodeResponse(saved)
			if err != nil {
				return zero, err
			}
			savedIntent, err := j.Format.DecodeIntent(saved)
			if err != nil {
				return zero, err
			}
			if err := authorizeAndVerifyReplay(ctx, q, savedIntent, savedResponse); err != nil {
				return zero, err
			}
			if !j.Equal(savedIntent, intent) {
				return zero, idempotency.ErrMismatch
			}
			return savedResponse, nil
		},
	})
}
