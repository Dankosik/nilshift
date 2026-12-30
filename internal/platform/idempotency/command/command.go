package command

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

var (
	ErrInvalid      = errors.New("invalid idempotent command")
	ErrDenied       = errors.New("access denied")
	ErrEffectFailed = errors.New("mandatory command effect failed")
)

func Required(err error) error {
	if err == nil {
		return nil
	}
	return errors.Join(ErrEffectFailed, err)
}

type Op[T any] struct {
	Scope              idempotency.Scope
	Observation        Observation
	CheckBeforeLookup  func() error
	PrepareCandidateTx func(context.Context, pgx.Tx) (T, idempotency.Receipt, error)
	ApplyWinnerTx      func(ctx context.Context, tx pgx.Tx, candidate T, acceptedAt time.Time) error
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
		if !validReceiptScope(op.Scope) || op.PrepareCandidateTx == nil || op.ApplyWinnerTx == nil || op.Replay == nil {
			return zero, "", ErrInvalid
		}
		return op.execute(ctx, db)
	})
}

func validReceiptScope(s idempotency.Scope) bool {
	return idempotency.ValidOperation(s.Operation) && strict.ValidUUID(s.TenantID) &&
		strict.ValidUUID(s.PrincipalID) && strict.ValidUUID(s.Key)
}

func (op Op[T]) execute(ctx context.Context, db postgres.Operation) (T, idempotency.Outcome, error) {
	type result struct {
		value   T
		outcome idempotency.Outcome
	}

	lookup := func(ctx context.Context, conn *pgx.Conn) (res result, found bool, err error) {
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
	save := func(ctx context.Context, tx pgx.Tx) (res result, decision postgres.Decision, err error) {
		candidate, receipt, err := op.PrepareCandidateTx(ctx, tx)
		if err != nil {
			return result{}, 0, err
		}
		saved, inserted, acceptedAt, err := idempotency.SaveTx(ctx, tx, op.Scope, receipt)
		if err != nil {
			return result{}, 0, err
		}
		if inserted {
			if err := op.ApplyWinnerTx(ctx, tx, candidate, acceptedAt); err != nil {
				effectFailed = errors.Is(err, ErrEffectFailed)
				return result{}, 0, err
			}
			return result{value: candidate, outcome: idempotency.OutcomeCreated}, postgres.CommitChanges, nil
		}

		start := time.Now()
		winner, err := op.Replay(ctx, tx, saved)
		if err != nil {
			return result{}, 0, err
		}
		_ = db.Observe(ctx, "replay", start, nil)
		return result{value: winner, outcome: idempotency.OutcomeReplayedRace}, postgres.ReturnExisting, nil
	}

	got, err := db.Write(ctx, lookup, save)
	if effectFailed {
		got.outcome = idempotency.OutcomeAborted
	}
	return got.value, got.outcome, err
}

func IsOutcomeUnknown(err error) bool {
	return errors.Is(err, postgres.ErrCommitUnknown) || errors.Is(err, idempotency.ErrUnresolved)
}
