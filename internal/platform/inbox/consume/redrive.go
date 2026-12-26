package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
)

const investigating = "investigating"

var (
	ErrQuarantineNotFound = errors.New("inbox quarantine row not found")
	ErrQuarantineClosed   = errors.New("inbox quarantine row already closed")
)

func Redrive(ctx context.Context, pool *pgxpool.Pool, quarantineID uuid.UUID, apply Apply) error {
	return Transact(ctx, pool, func(tx pgx.Tx) error {
		return RedriveTx(ctx, tx, quarantineID, apply)
	})
}

func RedriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Apply) error {
	if quarantineID == uuid.Nil() || apply == nil {
		return ErrConfig
	}
	if tx == nil {
		return ErrAccess
	}
	target, err := loadOpenQuarantineForUpdate(ctx, tx, quarantineID)
	if err != nil {
		return err
	}
	d, id := target.delivery, target.identity
	ctx, span := d.Message.StartRetryAttempt(ctx, "inbox.redrive")
	defer span.End()
	inserted, err := recordReceiptTx(ctx, tx, d, id)
	if err != nil {
		return err
	}
	if inserted {
		reservation := &redriveReceipt{tx: tx, consumer: d.LogicalConsumer, identity: id}
		defer reservation.release()
		if err := apply(ctx, tx, d, Receipt{reservation: reservation}); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_quarantine
		SET resolution_state = 'resolved_redriven', last_seen_at = clock_timestamp()
		WHERE quarantine_id = $1 AND resolution_state = $2`, quarantineID.String(), investigating)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQuarantineClosed
	}
	return nil
}

type redriveReceipt struct {
	tx       pgx.Tx
	consumer string
	identity event.Identity
}

func (r *redriveReceipt) release() {
	*r = redriveReceipt{}
}

func (r Receipt) reserved(db RowQuerier, d Delivery, id event.Identity) bool {
	pending := r.reservation
	return pending != nil && pending.tx != nil && pending.tx == db &&
		pending.consumer == d.LogicalConsumer && pending.identity == id
}

type redriveTarget struct {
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
	return redriveTarget{delivery: d, identity: id}, nil
}
