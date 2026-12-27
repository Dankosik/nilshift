package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
)

var ErrQuarantineMismatch = errors.New("inconsistent delivery at quarantine coordinates")

const investigating = "investigating"

type Reason string

const (
	Invalid      Reason = "invalid"
	Incompatible Reason = "incompatible"
	Conflict     Reason = "conflict"
	Exhausted    Reason = "exhausted"
	Missing      Reason = "missing"
)

func quarantineReason(err error) Reason {
	switch {
	case errors.Is(err, ErrInvalid):
		return Invalid
	case errors.Is(err, ErrIncompatible):
		return Incompatible
	case errors.Is(err, ErrConflict):
		return Conflict
	default:
		return ""
	}
}

func CaptureTx(ctx context.Context, tx pgx.Tx, d Delivery, reason Reason) error {
	switch reason {
	case Invalid, Incompatible, Conflict, Exhausted, Missing:
	default:
		return errors.New("invalid quarantine reason")
	}
	headers, err := event.MarshalHeader(d.Message.Header)
	if err != nil {
		return err
	}
	digest := d.Message.PayloadSHA256()
	tag, err := tx.Exec(ctx, `INSERT INTO app.inbox_quarantine
        (logical_consumer, stream, stream_generation, stream_sequence, subject,
         original_headers, original_payload, payload_sha256, event_id, failure_code)
        VALUES ($1,$2,$3,$4,$5,$6,coalesce($7::bytea,''::bytea),$8,NULLIF($9,'')::uuid,$10)
        ON CONFLICT (logical_consumer, stream, stream_generation, stream_sequence)
        DO NOTHING`,
		d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject,
		headers, d.Message.Data, digest, event.ExtractID(d.Message), string(reason))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var same bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.inbox_quarantine
 WHERE logical_consumer=$1 AND stream=$2 AND stream_generation=$3 AND stream_sequence=$4
 AND subject=$5 AND original_headers=$6 AND original_payload=coalesce($7::bytea,''::bytea)
 AND payload_sha256=$8)`, d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject, headers, d.Message.Data, digest).Scan(&same)
	if err != nil {
		return err
	}
	if !same {
		return ErrQuarantineMismatch
	}
	return nil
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
