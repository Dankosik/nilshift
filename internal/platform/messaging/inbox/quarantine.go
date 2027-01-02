package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/telemetry/correlation"
)

const (
	stateInvestigating    = "investigating"
	stateResolvedRedriven = "resolved_redriven"

	insertQuarantineSQL = `INSERT INTO app.inbox_quarantine
		(logical_consumer, stream, stream_generation, stream_sequence, subject,
		 original_payload, payload_sha256, event_id, traceparent, failure_code)
		VALUES ($1, $2, $3, $4, $5, $6, encode(sha256($6), 'hex'),
			NULLIF($7, '')::uuid, NULLIF($8, ''), $9)
		ON CONFLICT (logical_consumer, stream, stream_generation, stream_sequence) DO NOTHING
		RETURNING quarantine_id, resolution_state`

	matchQuarantineSQL = `SELECT quarantine_id, resolution_state
		FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream=$2 AND stream_generation=$3 AND stream_sequence=$4
			AND subject=$5 AND original_payload=$6
			AND payload_sha256=encode(sha256(original_payload), 'hex')`
)

// Reason classifies why a delivery was captured into app.inbox_quarantine.
type Reason string

const (
	// Invalid records a malformed envelope or payload.
	Invalid Reason = "invalid"
	// Incompatible records an unexpected or unsupported subject.
	Incompatible Reason = "incompatible"
	// Conflict records an identity or post-condition conflict.
	Conflict Reason = "conflict"
	// Exhausted records a delivery that failed on its final broker attempt.
	Exhausted Reason = "exhausted"
	// Missing records a valid delivery captured out-of-band for manual redrive.
	Missing Reason = "missing"
)

func (r Reason) valid() bool {
	switch r {
	case Invalid, Incompatible, Conflict, Exhausted, Missing:
		return true
	default:
		return false
	}
}

// CaptureTx idempotently inserts a quarantine record for d and reason inside
// tx, returning ErrAccess if tx is nil and ErrQuarantineMismatch if a
// conflicting payload already occupies the same stream coordinates.
func CaptureTx(ctx context.Context, tx pgx.Tx, d Delivery, reason Reason) error {
	if !reason.valid() {
		return errInvalidReason
	}
	if isNilHandle(tx) {
		return ErrAccess
	}
	var eventID string
	if id, err := event.Parse(d.Message); err == nil {
		eventID = id.ID
	}
	_, err := captureQuarantineTx(ctx, tx, d, eventID, reason)
	return err
}

type quarantineCase struct {
	id    uuid.UUID
	state string
}

func captureQuarantineTx(ctx context.Context, tx pgx.Tx, d Delivery, eventID string, reason Reason) (quarantineCase, error) {
	payload := d.Message.Data
	if payload == nil {
		payload = []byte{}
	}
	var c quarantineCase
	err := tx.QueryRow(ctx, insertQuarantineSQL,
		d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject,
		payload, eventID, correlation.Traceparent(ctx), string(reason),
	).Scan(&c.id, &c.state)
	if !errors.Is(err, pgx.ErrNoRows) {
		return c, err
	}
	err = tx.QueryRow(ctx, matchQuarantineSQL,
		d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject, payload,
	).Scan(&c.id, &c.state)
	if errors.Is(err, pgx.ErrNoRows) {
		return quarantineCase{}, ErrQuarantineMismatch
	}
	return c, err
}
