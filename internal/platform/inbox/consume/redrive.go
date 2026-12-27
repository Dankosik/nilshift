package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	ErrQuarantineNotFound = errors.New("inbox quarantine row not found")
	ErrQuarantineClosed   = errors.New("inbox quarantine row already closed")
	ErrNotApplied         = errors.New("inbox event not applied")
)

func Redrive(ctx context.Context, pool *pgxpool.Pool, quarantineID uuid.UUID, apply Handler) error {
	if !apply.Valid() {
		return configerr.ErrAssembly
	}
	if err := CheckRedriveAccess(ctx, pool); err != nil {
		return err
	}
	return Transact(ctx, pool, func(tx pgx.Tx) error {
		return RedriveTx(ctx, tx, quarantineID, apply)
	})
}

func RedriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Handler) error {
	return redriveTx(ctx, tx, quarantineID, apply, nil)
}

type Verification func(context.Context, pgx.Tx, Delivery, event.Identity) error

func RedriveVerifiedTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Handler, verify Verification) error {
	if verify == nil {
		return configerr.ErrAssembly
	}
	return redriveTx(ctx, tx, quarantineID, apply, verify)
}

func redriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Handler, verify Verification) error {
	if !apply.Valid() {
		return configerr.ErrAssembly
	}
	if quarantineID == uuid.Nil() {
		return ErrInvalid
	}
	if tx == nil {
		return ErrAccess
	}
	target, err := loadOpenQuarantineForUpdate(ctx, tx, quarantineID)
	if err != nil {
		return err
	}
	return redriveLocked(ctx, tx, apply, verify, target)
}

func redriveLocked(ctx context.Context, tx pgx.Tx, apply Handler, verify Verification, target redriveTarget) error {
	d, id := target.delivery, target.identity
	ctx, span := d.Message.StartRetryAttempt(ctx, "inbox.redrive")
	defer span.End()
	found, err := d.Match(ctx, tx, id)
	if err != nil {
		return err
	}
	if !found {
		if err := apply.ApplyTx(ctx, tx, d); err != nil {
			return err
		}
		found, err = d.Match(ctx, tx, id)
		if err != nil {
			return err
		}
		if !found {
			return ErrNotApplied
		}
	}
	if apply.Ordered() {
		if err := apply.verifyRevision(ctx, tx, d, id); err != nil {
			return err
		}
	}
	if verify != nil {
		if err := verify(ctx, tx, d, id); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_quarantine
		SET resolution_state = 'resolved_redriven', last_seen_at = clock_timestamp()
		WHERE quarantine_id = $1 AND resolution_state = $2`, target.caseID.String(), investigating)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQuarantineClosed
	}
	return nil
}
