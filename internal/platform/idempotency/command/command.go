// Package command orchestrates idempotent PostgreSQL write workflows across
// three patterns:
//   - JSON: typed JSON receipt command storing intent and response in app.request_receipt.
//   - Run: explicit receipt command (Op) for custom receipt encoding or replay logic.
//   - RunHistory: business-history command (History) when product tables prove
//     the original intent and decision without app.request_receipt.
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
	// ErrInvalid reports misconfigured command callbacks, format settings, or scope values.
	ErrInvalid = errors.New("invalid idempotent command")
	// ErrDenied reports that authorization failed before or during replay.
	ErrDenied = errors.New("access denied")
	// ErrEffectFailed marks a mandatory winning-transaction effect failure so the
	// command rolls back, records idempotency.OutcomeAborted, and maps to unavailable.
	ErrEffectFailed = errors.New("mandatory command effect failed")
)

// Required wraps err with ErrEffectFailed so mandatory winning-transaction
// effects (such as durable jobs or required side-effect rows) record
// idempotency.OutcomeAborted and translate to dependency unavailability instead
// of an unclassified failure. Returns nil if err is nil.
func Required(err error) error {
	if err == nil {
		return nil
	}
	return errors.Join(ErrEffectFailed, err)
}

// Op configures an explicit receipt-backed idempotent command executed by Run.
type Op[T any] struct {
	// Scope identifies the receipt key; ValidForReceipt must be true.
	Scope idempotency.Scope
	// Observation configures command logs and domain error classification.
	Observation Observation
	// CheckBeforeLookup runs before any database access to validate inputs or
	// caller authorization; returning an error aborts before lookup.
	CheckBeforeLookup func() error
	// PrepareCandidateTx builds the candidate value and Receipt inside the write
	// transaction before attempting to insert into app.request_receipt.
	PrepareCandidateTx func(context.Context, pgx.Tx) (T, idempotency.Receipt, error)
	// ApplyWinnerTx executes the winning write and mandatory effects inside the
	// same transaction after receipt insertion succeeds. acceptedAt is the
	// database clock_timestamp() returned by app.request_receipt insertion.
	// Mandatory effect failures MUST be wrapped with Required.
	ApplyWinnerTx func(ctx context.Context, tx pgx.Tx, candidate T, acceptedAt time.Time) error
	// Replay rechecks current authorization, compares intent, and decodes the
	// winning value when an existing receipt is found on lookup or race conflict.
	Replay func(context.Context, idempotency.RowQuerier, idempotency.Receipt) (T, error)
}

// Run executes an explicit receipt-backed command under db's write budget.
// It runs CheckBeforeLookup, looks up an existing receipt for Replay, and on
// miss elects a single writer via idempotency.SaveTx. The winner commits
// receipt + ApplyWinnerTx atomically; losing concurrent callers roll back and
// return the winner via Replay with idempotency.OutcomeReplayedRace.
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
		if !op.valid() {
			return zero, "", ErrInvalid
		}
		return op.execute(ctx, db)
	})
}

func (op Op[T]) valid() bool {
	return op.Scope.ValidForReceipt() &&
		op.PrepareCandidateTx != nil &&
		op.ApplyWinnerTx != nil &&
		op.Replay != nil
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
		if err != nil {
			return result{}, true, err
		}
		return result{value: value, outcome: idempotency.OutcomeReplayed}, true, nil
	}

	var effectFailed bool
	save := func(ctx context.Context, tx pgx.Tx) (result, postgres.Decision, error) {
		candidate, receipt, err := op.PrepareCandidateTx(ctx, tx)
		if err != nil {
			return result{}, 0, err
		}
		saved, err := idempotency.SaveTx(ctx, tx, op.Scope, receipt)
		if err != nil {
			return result{}, 0, err
		}
		if saved.Inserted {
			if err := op.ApplyWinnerTx(ctx, tx, candidate, saved.AcceptedAt); err != nil {
				effectFailed = errors.Is(err, ErrEffectFailed)
				return result{}, 0, err
			}
			return result{value: candidate, outcome: idempotency.OutcomeCreated}, postgres.CommitChanges, nil
		}

		start := time.Now()
		winner, err := op.Replay(ctx, tx, saved.Receipt)
		if err != nil {
			return result{}, 0, err
		}
		_ = db.Observe(ctx, "replay", start, nil)
		return result{value: winner, outcome: idempotency.OutcomeReplayedRace}, postgres.ReturnExisting, nil
	}

	got, err := db.Write(ctx, lookup, save)
	if err != nil {
		var zero T
		if effectFailed {
			return zero, idempotency.OutcomeAborted, err
		}
		return zero, "", err
	}
	return got.value, got.outcome, nil
}

// IsOutcomeUnknown reports whether err is postgres.ErrCommitUnknown or
// idempotency.ErrUnresolved, meaning the write may have committed and callers
// must recover against authoritative state rather than assuming rollback.
func IsOutcomeUnknown(err error) bool {
	return errors.Is(err, postgres.ErrCommitUnknown) || errors.Is(err, idempotency.ErrUnresolved)
}
