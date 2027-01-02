package inbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

// Process executes apply for d in a ReadCommitted transaction. On permanent
// errors (ErrInvalid, ErrIncompatible, ErrConflict) or when d.Final is true,
// it commits a quarantine row and returns ErrQuarantined; uncertain commits
// return ErrUncertain without quarantining.
func Process(ctx context.Context, pool *pgxpool.Pool, d Delivery, apply Handler) error {
	return processDelivery(ctx, 0, pool, d, apply)
}

func processDelivery(ctx context.Context, workBudget time.Duration, pool *pgxpool.Pool, d Delivery, apply Handler) error {
	if !apply.accepts(d) {
		return configerr.ErrAssembly
	}
	if pool == nil {
		return ErrAccess
	}
	work := ctx
	if workBudget > 0 {
		var cancel context.CancelFunc
		work, cancel = context.WithTimeout(ctx, workBudget)
		defer cancel()
	}
	err := Transact(work, pool, func(tx pgx.Tx) error {
		return apply.ApplyTx(work, tx, d)
	})
	if err == nil {
		return nil
	}
	reason, err := quarantineReason(err, d.Final)
	if reason == "" {
		return err
	}
	if err := Transact(ctx, pool, func(tx pgx.Tx) error {
		return CaptureTx(ctx, tx, d, reason)
	}); err != nil {
		return err
	}
	deliveryLogger(d).InfoContext(ctx, "inbox_quarantined", slog.String("reason", string(reason)))
	return ErrQuarantined
}

func quarantineReason(err error, final bool) (Reason, error) {
	switch {
	case errors.Is(err, ErrUncertain):
		if errors.Is(err, ErrQuarantined) {
			return "", ErrUncertain
		}
		return "", err
	case errors.Is(err, ErrInvalid):
		return Invalid, nil
	case errors.Is(err, ErrIncompatible):
		return Incompatible, nil
	case errors.Is(err, ErrConflict):
		return Conflict, nil
	case final:
		return Exhausted, nil
	case errors.Is(err, ErrQuarantined):
		return "", errForgedQuarantine
	default:
		return "", err
	}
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
