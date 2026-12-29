package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/correlation"
)

var (
	ErrQuarantineMismatch = errors.New("inconsistent delivery at quarantine coordinates")
	ErrReceiptExists      = errors.New("inbox receipt already exists")
)

const investigating = "investigating"

type Reason string

const (
	Invalid      Reason = "invalid"
	Incompatible Reason = "incompatible"
	Conflict     Reason = "conflict"
	Exhausted    Reason = "exhausted"
	Missing      Reason = "missing"
)

func (h Handler) CaptureMissing(ctx context.Context, pool *pgxpool.Pool, d Delivery) (uuid.UUID, error) {
	if !h.accepts(d) {
		return uuid.Nil(), configerr.ErrAssembly
	}
	id, err := event.Parse(d.Message)
	if err != nil {
		return uuid.Nil(), err
	}
	if err := h.validate(d.clone().Message, id); err != nil {
		return uuid.Nil(), err
	}
	var captured quarantineCase
	err = Transact(ctx, pool, func(tx pgx.Tx) error {
		found, err := d.Match(ctx, tx, id)
		if err != nil {
			return err
		}
		if found {
			return ErrReceiptExists
		}
		captured, err = d.captureTx(ctx, tx, id.ID, Missing)
		if err != nil {
			return err
		}
		if captured.state != investigating {
			return ErrQuarantineClosed
		}
		return nil
	})
	if err != nil {
		return uuid.Nil(), err
	}
	return captured.id, nil
}

func CaptureTx(ctx context.Context, tx pgx.Tx, d Delivery, reason Reason) error {
	switch reason {
	case Invalid, Incompatible, Conflict, Exhausted, Missing:
	default:
		return errors.New("invalid quarantine reason")
	}
	id, _ := event.Parse(d.Message)
	_, err := d.captureTx(ctx, tx, id.ID, reason)
	return err
}

type quarantineCase struct {
	id    uuid.UUID
	state string
}

func (d Delivery) captureTx(ctx context.Context, tx pgx.Tx, eventID string, reason Reason) (quarantineCase, error) {
	payload := d.Message.Data
	if payload == nil {
		payload = []byte{}
	}
	var c quarantineCase
	err := tx.QueryRow(ctx, `INSERT INTO app.inbox_quarantine
		(logical_consumer, stream, stream_generation, stream_sequence, subject,
		 original_payload, payload_sha256, event_id, traceparent, failure_code)
		VALUES ($1, $2, $3, $4, $5, $6, encode(sha256($6), 'hex'),
			NULLIF($7, '')::uuid, NULLIF($8, ''), $9)
		ON CONFLICT (logical_consumer, stream, stream_generation, stream_sequence) DO NOTHING
		RETURNING quarantine_id, resolution_state`,
		d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject,
		payload, eventID, correlation.Traceparent(ctx), string(reason)).Scan(&c.id, &c.state)
	if !errors.Is(err, pgx.ErrNoRows) {
		return c, err
	}

	err = tx.QueryRow(ctx, `SELECT quarantine_id, resolution_state FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream=$2 AND stream_generation=$3 AND stream_sequence=$4
		AND subject=$5 AND original_payload=$6
		AND payload_sha256=encode(sha256(original_payload), 'hex')`,
		d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject, payload).Scan(&c.id, &c.state)
	if errors.Is(err, pgx.ErrNoRows) {
		return quarantineCase{}, ErrQuarantineMismatch
	}
	return c, err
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
	err := tx.QueryRow(ctx, `SELECT logical_consumer, stream, stream_generation, stream_sequence,
		subject, original_payload, payload_sha256,
		coalesce(event_id::text, ''), resolution_state, coalesce(traceparent,'')
		FROM app.inbox_quarantine WHERE quarantine_id = $1 FOR UPDATE`, quarantineID.String()).Scan(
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
	if state != investigating {
		return redriveTarget{}, ErrQuarantineClosed
	}

	id, err := event.Parse(d.Message)
	if err != nil || id.DigestHex() != digest || (storedID != "" && id.ID != storedID) {
		return redriveTarget{}, ErrInvalid
	}
	return redriveTarget{delivery: d, identity: id, parent: parent}, nil
}
