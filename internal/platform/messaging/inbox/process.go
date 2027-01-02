package inbox

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	// ErrUncertain indicates a commit outcome could not be confirmed (wrapping postgres.ErrCommitUnknown) or downstream verification was inconclusive; callers must not ACK or Term.
	ErrUncertain = errors.New("inbox commit uncertain")
	// ErrQuarantined indicates the delivery failed permanently or exhausted retries and was durably recorded in app.inbox_quarantine.
	ErrQuarantined = errors.New("inbox quarantine committed")
)

// Process executes apply for d in a ReadCommitted transaction. On permanent
// errors (ErrInvalid, ErrIncompatible, ErrConflict) or when d.Final is true,
// it commits a quarantine row and returns ErrQuarantined; uncertain commits
// return ErrUncertain without quarantining.
func Process(ctx context.Context, pool *pgxpool.Pool, d Delivery, apply Handler) error {
	return process(ctx, ctx, pool, d, apply)
}

func process(ctx, work context.Context, pool *pgxpool.Pool, d Delivery, apply Handler) error {
	if !apply.accepts(d) {
		return configerr.ErrAssembly
	}
	if pool == nil {
		return ErrAccess
	}
	err := Transact(work, pool, func(tx pgx.Tx) error {
		return apply.ApplyTx(work, tx, d)
	})
	var reason Reason
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrUncertain):
		if errors.Is(err, ErrQuarantined) {
			return ErrUncertain
		}
		return err
	case errors.Is(err, ErrInvalid):
		reason = Invalid
	case errors.Is(err, ErrIncompatible):
		reason = Incompatible
	case errors.Is(err, ErrConflict):
		reason = Conflict
	case d.Final:
		reason = Exhausted
	case errors.Is(err, ErrQuarantined):
		return errors.New("handler cannot confirm quarantine")
	default:
		return err
	}
	err = Transact(ctx, pool, func(tx pgx.Tx) error {
		return CaptureTx(ctx, tx, d, reason)
	})
	if err != nil {
		return err
	}
	deliveryLogger(d).InfoContext(ctx, "inbox_quarantined", slog.String("reason", string(reason)))
	return ErrQuarantined
}

// Transact runs work inside a ReadCommitted PostgreSQL transaction and wraps
// postgres.ErrCommitUnknown with ErrUncertain so callers preserve commit
// uncertainty.
func Transact(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	if work == nil {
		return configerr.ErrAssembly
	}
	if pool == nil {
		return ErrAccess
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := work(tx); err != nil {
		return err
	}
	err = postgres.Commit(ctx, tx)
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return errors.Join(ErrUncertain, err)
	}
	return err
}
