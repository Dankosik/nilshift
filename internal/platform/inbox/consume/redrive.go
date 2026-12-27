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

const investigating = "investigating"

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

type redriveTarget struct {
	caseID   uuid.UUID
	delivery Delivery
	identity event.Identity
}

func loadOpenQuarantineForUpdate(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID) (redriveTarget, error) {
	var (
		d        Delivery
		rawHdrs  []byte
		digest   string
		storedID string
		state    string
	)
	err := tx.QueryRow(ctx, `SELECT logical_consumer, stream, stream_generation, stream_sequence,
		subject, original_headers, original_payload, payload_sha256,
		coalesce(event_id::text, ''), resolution_state
		FROM app.inbox_quarantine WHERE quarantine_id = $1 FOR UPDATE`, quarantineID.String()).Scan(
		&d.LogicalConsumer, &d.Stream, &d.Generation, &d.Sequence,
		&d.Message.Subject, &rawHdrs, &d.Message.Data, &digest,
		&storedID, &state,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return redriveTarget{}, ErrQuarantineNotFound
	}
	if err != nil {
		return redriveTarget{}, err
	}
	if state != investigating {
		return redriveTarget{}, ErrQuarantineClosed
	}
	hdrs, err := event.UnmarshalHeader(rawHdrs)
	if err != nil {
		return redriveTarget{}, ErrInvalid
	}
	d.Message.Header = hdrs
	id, err := event.Parse(d.Message)
	if err != nil || id.SHA256 != digest || (storedID != "" && id.ID != storedID) {
		return redriveTarget{}, ErrInvalid
	}
	return redriveTarget{caseID: quarantineID, delivery: d, identity: id}, nil
}
