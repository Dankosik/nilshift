package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/telemetry/correlation"
)

const (
	lockQuarantineForRedriveSQL = `SELECT logical_consumer, stream, stream_generation, stream_sequence,
		subject, original_payload, payload_sha256,
		coalesce(event_id::text, ''), resolution_state, coalesce(traceparent, '')
		FROM app.inbox_quarantine
		WHERE quarantine_id = $1
		FOR UPDATE`

	resolveQuarantineSQL = `UPDATE app.inbox_quarantine
		SET resolution_state = $3
		WHERE quarantine_id = $1 AND resolution_state = $2`
)

// Redrive verifies redrive privileges and atomically redrives the open
// quarantine row quarantineID through apply, marking it resolved_redriven.
func Redrive(ctx context.Context, pool *pgxpool.Pool, quarantineID uuid.UUID, apply Handler) error {
	if !apply.Valid() {
		return configerr.ErrAssembly
	}
	if quarantineID == uuid.Nil() {
		return ErrInvalid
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
	if quarantineID == uuid.Nil() {
		return ErrInvalid
	}
	if isNilHandle(tx) {
		return ErrAccess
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
	target, err := loadOpenQuarantineForUpdate(ctx, tx, quarantineID)
	if err != nil {
		return err
	}
	if target.delivery.LogicalConsumer != apply.consumer {
		return ErrConflict
	}
	if parent := correlation.ParseTraceparent(target.parent); parent.IsValid() {
		trace.SpanFromContext(ctx).AddLink(trace.Link{SpanContext: parent})
	}
	if err := apply.impl.redriveTx(ctx, tx, target.delivery, target.identity); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, resolveQuarantineSQL, quarantineID.String(), stateInvestigating, stateResolvedRedriven)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQuarantineClosed
	}
	return nil
}

type redriveTarget struct {
	delivery Delivery
	identity event.Identity
	parent   string
}

func loadOpenQuarantineForUpdate(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID) (redriveTarget, error) {
	var (
		d        Delivery
		parent   string
		digest   string
		storedID string
		state    string
	)
	err := tx.QueryRow(ctx, lockQuarantineForRedriveSQL, quarantineID.String()).Scan(
		&d.LogicalConsumer, &d.Stream, &d.Generation, &d.Sequence,
		&d.Message.Subject, &d.Message.Data, &digest,
		&storedID, &state, &parent,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return redriveTarget{}, ErrQuarantineNotFound
	}
	if err != nil {
		return redriveTarget{}, err
	}
	if state != stateInvestigating {
		return redriveTarget{}, ErrQuarantineClosed
	}
	id, err := event.Parse(d.Message)
	if err != nil || id.DigestHex() != digest || (storedID != "" && id.ID != storedID) {
		return redriveTarget{}, ErrInvalid
	}
	return redriveTarget{delivery: d, identity: id, parent: parent}, nil
}
