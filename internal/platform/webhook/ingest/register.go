package ingest

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

func register[T any](ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], n Notice[T], hash []byte, equivalent func(a, b T) bool) (string, bool, error) {
	var projection []byte
	if n.Status == Supported {
		encoded, err := json.Marshal(n.Projection)
		if err != nil {
			return "", false, err
		}
		projection = encoded
		id := uuid.NewV7().String()
		tag, err := tx.Exec(ctx, `INSERT INTO app.webhook_events
            (id,source_id,provider_event_id,event_type,body_hash,occurred_at,projection_version,projection)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (source_id,provider_event_id) DO NOTHING`,
			id, n.SourceID, n.EventID, n.Type, hash, n.OccurredAt, n.Version, projection)
		if err != nil {
			return "", false, err
		}
		if tag.RowsAffected() == 1 {
			return "accepted", true, enqueueTx(ctx, tx, client, id)
		}
	}

	var id, eventType string
	var prior evidence
	err := tx.QueryRow(ctx, `SELECT id,event_type,body_hash,projection_version,projection FROM app.webhook_events
        WHERE source_id=$1 AND provider_event_id=$2 FOR UPDATE`, n.SourceID, n.EventID).
		Scan(&id, &eventType, &prior.hash, &prior.version, &prior.projection)
	if errors.Is(err, pgx.ErrNoRows) && n.Status != Supported {
		return "ignored", false, nil
	}
	if err != nil {
		return "", false, err
	}
	reason := "type_changed"
	if eventType == n.Type {
		if n.Status == Incompatible {
			return "incompatible", false, nil
		}
		if matches(prior, n, hash, equivalent) {
			return "duplicate", false, nil
		}
		reason = "projection_changed"
	}

	rows, err := tx.Query(ctx, `SELECT body_hash,coalesce(projection_version,0),projection
        FROM app.webhook_conflicts WHERE receipt_id=$1 AND event_type=$2`, id, n.Type)
	if err != nil {
		return "", false, err
	}
	defer rows.Close()
	for rows.Next() {
		var c evidence
		if err := rows.Scan(&c.hash, &c.version, &c.projection); err != nil {
			return "", false, err
		}
		if matches(c, n, hash, equivalent) || (n.Status == Unsubscribed && c.version == 0) {
			return "conflict_repeat", false, nil
		}
	}
	if err := rows.Err(); err != nil {
		return "", false, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.webhook_conflicts
        (id,receipt_id,reason,event_type,body_hash,projection_version,projection)
        VALUES ($1,$2,$3,$4,$5,nullif($6::bigint,0),$7)`,
		uuid.NewV7().String(), id, reason, n.Type, hash, n.Version, projection)
	if err != nil {
		return "", false, err
	}
	if tag.RowsAffected() != 1 {
		return "", false, ErrAttempt
	}
	_, err = tx.Exec(ctx, `UPDATE app.webhook_events SET state='blocked', blocked_reason='conflict'
        WHERE id=$1 AND state='pending'`, id)
	return "conflict", true, err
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

func matches[T any](previous evidence, n Notice[T], hash []byte, equivalent func(a, b T) bool) bool {
	if bytes.Equal(previous.hash, hash) {
		return true
	}
	var stored T
	return previous.version == n.Version && n.Status == Supported &&
		json.Unmarshal(previous.projection, &stored) == nil && equivalent(stored, n.Projection)
}
