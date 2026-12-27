package inbox

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/configerr"
)

func HandleOrdered[T any](
	decode func(Delivery) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
) Handler {
	if effect == nil {
		return Handler{}
	}
	complete := func(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, fact T) error {
		if err := effect(ctx, tx, d, id, fact); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE app.inbox_revisions SET status='applied'
			WHERE logical_consumer=$1 AND event_id=$2 AND status='pending'`, d.LogicalConsumer, id.ID)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrConflict
		}
		return err
	}
	return orderedHandler(decode, complete, &orderedProfile{})
}

type orderedProfile struct {
	access string
	verify Verification
}

func (p orderedProfile) hasContinuation() bool { return p.verify != nil }

func (h Handler) Ordered() bool { return h.ordered != nil }

func HandleOrderedContinuation[T any](
	decode func(Delivery) (event.Identity, T, error),
	complete func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
	access string, verify Verification,
) Handler {
	if verify == nil || access == "" {
		return Handler{}
	}
	return orderedHandler(decode, complete, &orderedProfile{access: access, verify: verify})
}

func orderedHandler[T any](decode func(Delivery) (event.Identity, T, error), complete func(context.Context, pgx.Tx, Delivery, event.Identity, T) error, profile *orderedProfile) Handler {
	if decode == nil || complete == nil {
		return Handler{}
	}
	return Handler{ordered: profile, apply: func(ctx context.Context, tx pgx.Tx, d Delivery) error {
		id, fact, err := decode(d)
		if err != nil {
			return err
		}
		original, ready, err := retainRevision(ctx, tx, d, id)
		if err != nil || !ready {
			return err
		}
		if _, err := matchQuarantine(ctx, tx, original); err != nil {
			return err
		}
		inserted, err := recordReceiptTx(ctx, tx, original, id)
		if err != nil {
			return err
		}
		if !inserted {
			return ErrConflict
		}
		if err := complete(ctx, tx, original, id, fact); err != nil {
			return err
		}
		return checkApplied(ctx, tx, original, id)
	}}
}

func checkApplied(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT r.delivery FROM app.inbox_revisions r
		JOIN app.inbox i USING (logical_consumer,event_id)
		WHERE r.logical_consumer=$1 AND r.event_id=$2 AND r.entity=$3 AND r.revision=$4 AND r.status='applied'
		AND i.stream=r.delivery->>'Stream' AND i.stream_generation=r.delivery->>'Generation'
		AND i.stream_sequence::text=r.delivery->>'Sequence' FOR UPDATE OF r`,
		d.LogicalConsumer, id.ID, id.Entity, id.Revision).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrConflict
	}
	if err != nil {
		return err
	}
	_, err = originalDelivery(raw, d, id)
	return err
}

func originalDelivery(raw []byte, d Delivery, id event.Identity) (Delivery, error) {
	original, saved, ok := restoreDelivery(raw, d.LogicalConsumer, d.Stream, d.Generation)
	if !ok || saved != id {
		return Delivery{}, ErrConflict
	}
	return original, nil
}

func (h Handler) Match(ctx context.Context, tx pgx.Tx, d Delivery) (bool, error) {
	if !h.Ordered() {
		return false, configerr.ErrAssembly
	}
	if tx == nil {
		return false, ErrAccess
	}
	id, err := event.Parse(d.Message)
	if err != nil {
		return false, err
	}
	found, err := d.Match(ctx, tx, id)
	if err != nil || !found {
		return false, err
	}
	err = h.verifyRevision(ctx, tx, d, id)
	return err == nil, err
}

func (h Handler) verifyRevision(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
	if err := checkApplied(ctx, tx, d, id); err != nil {
		return err
	}
	if h.ordered.hasContinuation() {
		return h.ordered.verify(ctx, tx, d, id)
	}
	return nil
}

func retainRevision(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (Delivery, bool, error) {
	if id.Revision < 1 || id.Entity == "" {
		return Delivery{}, false, ErrInvalid
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.inbox_revisions
		(logical_consumer, event_id, entity, revision, delivery)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, d.LogicalConsumer, id.ID, id.Entity, id.Revision, d)
	if err != nil {
		return Delivery{}, false, err
	}
	var raw []byte
	var status string
	var ready bool
	err = tx.QueryRow(ctx, `SELECT delivery, status, ready FROM app.inbox_revisions
		WHERE logical_consumer=$1 AND event_id=$2 AND entity=$3 AND revision=$4 FOR UPDATE`,
		d.LogicalConsumer, id.ID, id.Entity, id.Revision).Scan(&raw, &status, &ready)
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, false, ErrConflict
	}
	if err != nil {
		return Delivery{}, false, err
	}
	original, err := originalDelivery(raw, d, id)
	if err != nil {
		return Delivery{}, false, err
	}
	switch status {
	case "pending":
		if !ready {
			found, err := d.Match(ctx, tx, id)
			if err != nil {
				return Delivery{}, false, err
			}
			if found {
				return Delivery{}, false, ErrConflict
			}
		}
		return original, ready, nil
	case "applied":
		found, err := d.Match(ctx, tx, id)
		if err == nil && !found {
			return Delivery{}, false, ErrConflict
		}
		return Delivery{}, false, err
	default:
		return Delivery{}, false, ErrConflict
	}
}

func restoreDelivery(raw []byte, logical, stream, generation string) (Delivery, event.Identity, bool) {
	var d Delivery
	if json.Unmarshal(raw, &d) != nil || logical == "" || d.LogicalConsumer != logical ||
		stream == "" || d.Stream != stream || generation == "" || d.Generation != generation || d.Sequence == 0 ||
		d.Sequence > math.MaxInt64 || d.Message.Data == nil {
		return Delivery{}, event.Identity{}, false
	}
	id, err := event.Parse(d.Message)
	if err != nil {
		return Delivery{}, event.Identity{}, false
	}
	return d, id, true
}
