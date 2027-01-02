package ingest

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/postgres"
)

type conflictReason string

const (
	conflictTypeChanged       conflictReason = "type_changed"
	conflictProjectionChanged conflictReason = "projection_changed"
)

const (
	insertWebhookEventSQL = `INSERT INTO app.webhook_events
		(id, source_id, provider_event_id, event_type, body_hash, occurred_at, projection_version, projection)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (source_id, provider_event_id) DO NOTHING`

	lockWebhookEventSQL = `SELECT id, event_type, body_hash, projection_version, projection
		FROM app.webhook_events
		WHERE source_id = $1 AND provider_event_id = $2
		FOR UPDATE`

	insertWebhookConflictSQL = `INSERT INTO app.webhook_conflicts
		(id, receipt_id, reason, event_type, body_hash, projection_version, projection)
		VALUES ($1, $2, $3, $4, $5, nullif($6::bigint, 0), $7)`

	blockPendingWebhookEventSQL = `UPDATE app.webhook_events
		SET state = 'blocked', blocked_reason = 'conflict'
		WHERE id = $1 AND state = 'pending'`

	attachRiverJobSQL = `UPDATE app.webhook_events
		SET river_job_id = $2
		WHERE id = $1 AND river_job_id IS NULL`

	selectWebhookConflictsSQL = `SELECT body_hash, coalesce(projection_version, 0), projection
		FROM app.webhook_conflicts
		WHERE receipt_id = $1 AND event_type = $2`
)

type delivery[T any] struct {
	Notice[T]
	hash       []byte
	equivalent func(a, b T) bool
}

type storedEvidence struct {
	hash       []byte
	version    int
	projection []byte
}

func (d *delivery[T]) register(ctx context.Context, db postgres.Operation, inserter *river.Client[pgx.Tx]) (receiptOutcome, error) {
	op, cancel := db.OperationContext(ctx)
	defer cancel()

	var projection []byte
	if d.Status == Supported {
		var err error
		projection, err = json.Marshal(d.Projection)
		if err != nil {
			return "", err
		}
	}

	return db.Write(op, nil, func(ctx context.Context, tx pgx.Tx) (receiptOutcome, postgres.Decision, error) {
		if d.Status == Incompatible {
			return d.handleRedeliveryTx(ctx, tx, nil)
		}
		return d.insertReceiptTx(ctx, tx, inserter, projection)
	})
}

func (d *delivery[T]) insertReceiptTx(
	ctx context.Context,
	tx pgx.Tx,
	inserter *river.Client[pgx.Tx],
	projection []byte,
) (receiptOutcome, postgres.Decision, error) {
	receiptID := uuid.NewV7().String()
	tag, err := tx.Exec(ctx, insertWebhookEventSQL,
		receiptID, d.SourceID, d.EventID, d.Type, d.hash, d.OccurredAt, d.Version, projection)
	if err != nil {
		return "", 0, err
	}
	if tag.RowsAffected() == 0 {
		return d.handleRedeliveryTx(ctx, tx, projection)
	}
	if err := enqueueReceiptTx(ctx, tx, inserter, receiptID); err != nil {
		return "", 0, err
	}
	return outcomeAccepted, postgres.CommitChanges, nil
}

func (d *delivery[T]) handleRedeliveryTx(ctx context.Context, tx pgx.Tx, projection []byte) (receiptOutcome, postgres.Decision, error) {
	var receiptID, storedType string
	var prior storedEvidence
	err := tx.QueryRow(ctx, lockWebhookEventSQL, d.SourceID, d.EventID).
		Scan(&receiptID, &storedType, &prior.hash, &prior.version, &prior.projection)
	if errors.Is(err, pgx.ErrNoRows) && d.Status == Incompatible {
		return outcomeIncompatible, postgres.ReturnExisting, nil
	}
	if err != nil {
		return "", 0, err
	}

	outcome, reason := d.classifyRedelivery(storedType, prior)
	if outcome != outcomeConflict {
		return outcome, postgres.ReturnExisting, nil
	}

	known, err := d.hasKnownConflictTx(ctx, tx, receiptID)
	if err != nil {
		return "", 0, err
	}
	if known {
		return outcomeConflictRepeat, postgres.ReturnExisting, nil
	}
	if err := d.recordConflictTx(ctx, tx, receiptID, reason, projection); err != nil {
		return "", 0, err
	}
	return outcomeConflict, postgres.CommitChanges, nil
}

func (d *delivery[T]) classifyRedelivery(storedType string, prior storedEvidence) (receiptOutcome, conflictReason) {
	switch {
	case storedType != d.Type:
		return outcomeConflict, conflictTypeChanged
	case d.Status == Incompatible:
		return outcomeIncompatible, ""
	case d.matches(prior):
		return outcomeDuplicate, ""
	default:
		return outcomeConflict, conflictProjectionChanged
	}
}

func (d *delivery[T]) recordConflictTx(ctx context.Context, tx pgx.Tx, receiptID string, reason conflictReason, projection []byte) error {
	tag, err := tx.Exec(ctx, insertWebhookConflictSQL,
		uuid.NewV7().String(), receiptID, string(reason), d.Type, d.hash, d.Version, projection)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrAttempt
	}
	_, err = tx.Exec(ctx, blockPendingWebhookEventSQL, receiptID)
	return err
}

func (d *delivery[T]) hasKnownConflictTx(ctx context.Context, tx pgx.Tx, receiptID string) (bool, error) {
	rows, err := tx.Query(ctx, selectWebhookConflictsSQL, receiptID, d.Type)
	if err != nil {
		return false, err
	}
	defer rows.Close()

	for rows.Next() {
		var conflict storedEvidence
		if err := rows.Scan(&conflict.hash, &conflict.version, &conflict.projection); err != nil {
			return false, err
		}
		if d.matches(conflict) {
			return true, nil
		}
	}
	return false, rows.Err()
}

func (d *delivery[T]) matches(prior storedEvidence) bool {
	if bytes.Equal(prior.hash, d.hash) {
		return true
	}
	if d.Status != Supported || prior.version != d.Version {
		return false
	}
	var stored T
	return json.Unmarshal(prior.projection, &stored) == nil && d.equivalent(stored, d.Projection)
}

func enqueueReceiptTx(ctx context.Context, tx pgx.Tx, inserter *river.Client[pgx.Tx], receiptID string) error {
	inserted, err := inserter.InsertTx(ctx, tx, Args{ReceiptID: receiptID}, nil)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, attachRiverJobSQL, receiptID, inserted.Job.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrAttempt
	}
	return nil
}
