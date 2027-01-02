package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/telemetry/correlation"
)

var (
	// ErrQuarantineNotFound indicates no app.inbox_quarantine row matches quarantineID.
	ErrQuarantineNotFound = errors.New("inbox quarantine row not found")
	// ErrQuarantineClosed indicates the quarantine row is no longer in the investigating state.
	ErrQuarantineClosed = errors.New("inbox quarantine row already closed")
)

// Redrive verifies redrive privileges and atomically redrives the open
// quarantine row quarantineID through apply, marking it resolved_redriven.
func Redrive(ctx context.Context, pool *pgxpool.Pool, quarantineID uuid.UUID, apply Handler) error {
	if !apply.Valid() {
		return configerr.ErrAssembly
	}
	if err := CheckRedriveAccess(ctx, pool); err != nil {
		return err
	}
	return traceRedrive(ctx, func(ctx context.Context) error {
		return Transact(ctx, pool, func(tx pgx.Tx) error {
			return redriveTx(ctx, tx, quarantineID, apply)
		})
	})
}

// RedriveTx executes Redrive inside a caller-owned transaction tx, locking the
// quarantine row FOR UPDATE, verifying payload digest and logical consumer,
// running apply and any HandleVerified check, and closing the row as
// resolved_redriven.
func RedriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Handler) error {
	if !apply.Valid() {
		return configerr.ErrAssembly
	}
	return traceRedrive(ctx, func(ctx context.Context) error {
		return redriveTx(ctx, tx, quarantineID, apply)
	})
}

func traceRedrive(ctx context.Context, work func(context.Context) error) error {
	ctx, span := correlation.StartAttempt(ctx, correlation.Attempt{Scope: "messaging", Name: "inbox.redrive"})
	failed := true
	defer func() {
		if failed {
			span.SetStatus(codes.Error, "inbox_redrive_failed")
		}
		span.End()
	}()
	err := work(ctx)
	failed = err != nil && !ctxerr.Canceled(ctx, err)
	return err
}

func redriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Handler) error {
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
	d, id := target.delivery, target.identity
	if d.LogicalConsumer != apply.consumer {
		return ErrConflict
	}
	if parent := correlation.ParseTraceparent(target.parent); parent.IsValid() {
		trace.SpanFromContext(ctx).AddLink(trace.Link{SpanContext: parent})
	}
	if err := apply.redrive(ctx, tx, d, id); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_quarantine
		SET resolution_state = 'resolved_redriven'
		WHERE quarantine_id = $1 AND resolution_state = $2`, quarantineID.String(), investigating)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQuarantineClosed
	}
	return nil
}
