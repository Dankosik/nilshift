package inbox

import (
	"context"
	"errors"
	"reflect"
	"sync"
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
)

func Redrive(ctx context.Context, pool *pgxpool.Pool, quarantineID uuid.UUID, apply Apply) error {
	return Transact(ctx, pool, func(tx pgx.Tx) error {
		return RedriveTx(ctx, tx, quarantineID, apply)
	})
}

func RedriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Apply) error {
	if apply == nil {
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
	d, id := target.delivery, target.identity
	key, ok := d.redriveKey(tx, id)
	if !ok {
		return configerr.ErrAssembly
	}
	ctx, span := d.Message.StartRetryAttempt(ctx, "inbox.redrive")
	defer span.End()
	inserted, err := recordReceiptTx(ctx, tx, d, id)
	if err != nil {
		return err
	}
	if inserted {
		if err := key.run(ctx, d, apply); err != nil {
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

var activeRedrives sync.Map

type redriveKey struct {
	tx       pgx.Tx
	consumer string
	identity event.Identity
}

func (d Delivery) redriveKey(db RowQuerier, id event.Identity) (redriveKey, bool) {
	tx, ok := db.(pgx.Tx)
	if !ok || !reflect.ValueOf(tx).Comparable() || tx != db {
		return redriveKey{}, false
	}
	return redriveKey{tx, d.LogicalConsumer, id}, true
}

func (k redriveKey) run(ctx context.Context, d Delivery, apply Apply) error {
	activeRedrives.Store(k, struct{}{})
	defer activeRedrives.Delete(k)
	return apply(ctx, k.tx, d)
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
