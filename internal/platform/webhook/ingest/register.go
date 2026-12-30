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

type delivery[T any] struct {
	Notice[T]
	hash       []byte
	equivalent func(a, b T) bool
}

func (d *delivery[T]) register(ctx context.Context, db postgres.Operation, client *river.Client[pgx.Tx]) (string, error) {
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

	return db.Write(op, nil, func(ctx context.Context, tx pgx.Tx) (string, postgres.Decision, error) {
		if d.Status == Incompatible {
			return d.redelivery(ctx, tx, nil)
		}
		id := uuid.NewV7().String()
		tag, err := tx.Exec(ctx, `INSERT INTO app.webhook_events
            (id,source_id,provider_event_id,event_type,body_hash,occurred_at,projection_version,projection)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (source_id,provider_event_id) DO NOTHING`,
			id, d.SourceID, d.EventID, d.Type, d.hash, d.OccurredAt, d.Version, projection)
		if err != nil {
			return "", 0, err
		}
		if tag.RowsAffected() == 0 {
			return d.redelivery(ctx, tx, projection)
		}
		if err := enqueueTx(ctx, tx, client, id); err != nil {
			return "", 0, err
		}
		return "accepted", postgres.CommitChanges, nil
	})
}

func (d *delivery[T]) redelivery(ctx context.Context, tx pgx.Tx, projection []byte) (outcome string, decision postgres.Decision, err error) {
	var id, eventType string
	var prior evidence
	err = tx.QueryRow(ctx, `SELECT id,event_type,body_hash,projection_version,projection FROM app.webhook_events
        WHERE source_id=$1 AND provider_event_id=$2 FOR UPDATE`, d.SourceID, d.EventID).
		Scan(&id, &eventType, &prior.hash, &prior.version, &prior.projection)
	if errors.Is(err, pgx.ErrNoRows) && d.Status == Incompatible {
		return "incompatible", postgres.ReturnExisting, nil
	}
	if err != nil {
		return "", 0, err
	}
	reason := "projection_changed"
	switch {
	case eventType != d.Type:
		reason = "type_changed"
	case d.Status == Incompatible:
		return "incompatible", postgres.ReturnExisting, nil
	case d.matches(prior):
		return "duplicate", postgres.ReturnExisting, nil
	}

	known, err := d.knownConflict(ctx, tx, id)
	if err != nil {
		return "", 0, err
	}
	if known {
		return "conflict_repeat", postgres.ReturnExisting, nil
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.webhook_conflicts
        (id,receipt_id,reason,event_type,body_hash,projection_version,projection)
        VALUES ($1,$2,$3,$4,$5,nullif($6::bigint,0),$7)`,
		uuid.NewV7().String(), id, reason, d.Type, d.hash, d.Version, projection)
	if err != nil {
		return "", 0, err
	}
	if tag.RowsAffected() != 1 {
		return "", 0, ErrAttempt
	}
	if _, err := tx.Exec(ctx, `UPDATE app.webhook_events SET state='blocked', blocked_reason='conflict'
        WHERE id=$1 AND state='pending'`, id); err != nil {
		return "", 0, err
	}
	return "conflict", postgres.CommitChanges, nil
}

func enqueueTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], id string) error {
	result, err := client.InsertTx(ctx, tx, Args{ReceiptID: id}, nil)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.webhook_events SET river_job_id=$2
        WHERE id=$1 AND river_job_id IS NULL`, id, result.Job.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrAttempt
	}
	return nil
}

type evidence struct {
	hash       []byte
	version    int
	projection []byte
}

func (d *delivery[T]) matches(previous evidence) bool {
	if bytes.Equal(previous.hash, d.hash) {
		return true
	}
	if d.Status != Supported || previous.version != d.Version {
		return false
	}
	var stored T
	return json.Unmarshal(previous.projection, &stored) == nil && d.equivalent(stored, d.Projection)
}

func (d *delivery[T]) knownConflict(ctx context.Context, tx pgx.Tx, receiptID string) (bool, error) {
	rows, err := tx.Query(ctx, `SELECT body_hash,coalesce(projection_version,0),projection
        FROM app.webhook_conflicts WHERE receipt_id=$1 AND event_type=$2`, receiptID, d.Type)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var conflict evidence
		if err := rows.Scan(&conflict.hash, &conflict.version, &conflict.projection); err != nil {
			return false, err
		}
		if d.matches(conflict) {
			return true, nil
		}
	}
	return false, rows.Err()
}
