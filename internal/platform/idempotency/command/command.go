package command

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

var (
	ErrInvalid      = errors.New("invalid idempotent command")
	ErrEffectFailed = errors.New("mandatory command effect failed")
)

type Op[T any] struct {
	Scope              idempotency.Scope
	Observation        Observation
	CheckBeforeLookup  func() error
	PrepareCandidateTx func(context.Context, pgx.Tx) (T, idempotency.Receipt, error)
	ApplyWinnerTx      func(context.Context, pgx.Tx, T) error
	Replay             func(context.Context, idempotency.RowQuerier, idempotency.Receipt) (T, error)
}

func Run[T any](parent context.Context, db postgres.Operation, op Op[T]) (T, idempotency.Outcome, error) {
	ctx, cancel := db.OperationContext(parent)
	defer cancel()
	return Observe(ctx, op.Scope, op.Observation, func(ctx context.Context) (T, idempotency.Outcome, error) {
		var zero T
		if op.CheckBeforeLookup == nil {
			return zero, "", ErrInvalid
		}
		if err := op.CheckBeforeLookup(); err != nil {
			return zero, "", err
		}
		if op.PrepareCandidateTx == nil || op.ApplyWinnerTx == nil || op.Replay == nil || !idempotency.ValidOperation(op.Scope.Operation) {
			return zero, "", ErrInvalid
		}
		return op.execute(ctx, db)
	})
}

func (op Op[T]) execute(ctx context.Context, db postgres.Operation) (T, idempotency.Outcome, error) {
	type result struct {
		value   T
		outcome idempotency.Outcome
	}
	lookup := func(ctx context.Context, conn *pgx.Conn) (result, bool, error) {
		saved, err := idempotency.Lookup(ctx, conn, op.Scope)
		if errors.Is(err, pgx.ErrNoRows) {
			return result{}, false, nil
		}
		if err != nil {
			return result{}, false, err
		}
		value, err := op.Replay(ctx, conn, saved)
		return result{value: value, outcome: idempotency.OutcomeReplayed}, true, err
	}
	var effectFailed bool
	got, err := db.Write(ctx, lookup, func(ctx context.Context, tx pgx.Tx) (result, bool, error) {
		value, candidateReceipt, err := op.PrepareCandidateTx(ctx, tx)
		if err != nil {
			return result{}, false, err
		}
		saved, inserted, err := idempotency.SaveTx(ctx, tx, op.Scope, candidateReceipt)
		if err != nil {
			return result{}, false, err
		}
		if !inserted {
			start := time.Now()
			winner, err := op.Replay(ctx, tx, saved)
			if err != nil {
				return result{}, false, err
			}
			_ = db.Observe(ctx, "replay", start, nil)
			return result{value: winner, outcome: idempotency.OutcomeReplayedRace}, false, nil
		}
		if err := op.ApplyWinnerTx(ctx, tx, value); err != nil {
			effectFailed = errors.Is(err, ErrEffectFailed)
			return result{}, false, err
		}
		return result{value: value, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if effectFailed {
		got.outcome = idempotency.OutcomeAborted
	}
	return got.value, got.outcome, err
}

func IsOutcomeUnknown(err error) bool {
	return errors.Is(err, postgres.ErrCommitUnknown) || errors.Is(err, idempotency.ErrUnresolved)
}
