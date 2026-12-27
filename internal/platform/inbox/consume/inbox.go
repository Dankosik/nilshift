package inbox

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"math"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	ErrConflict     = errors.New("inbox identity conflict")
	ErrInvalid      = event.ErrInvalid
	ErrIncompatible = event.ErrUnsupported
)

type Delivery struct {
	LogicalConsumer string        `json:"LogicalConsumer"`
	Stream          string        `json:"Stream"`
	Generation      string        `json:"Generation"`
	Sequence        uint64        `json:"Sequence"`
	Message         event.Message `json:"Message"`
	Final           bool          `json:"Final"`
}

type Handler struct {
	apply   func(context.Context, pgx.Tx, Delivery) error
	ordered *orderedProfile
}

func (h Handler) Valid() bool { return h.apply != nil }

func (h Handler) ApplyTx(ctx context.Context, tx pgx.Tx, d Delivery) error {
	if !h.Valid() {
		return configerr.ErrAssembly
	}
	if tx == nil {
		return ErrAccess
	}
	return h.apply(ctx, tx, d)
}

func Handle[T any](decode func(event.Message) (event.Identity, T, error), effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error) Handler {
	if decode == nil || effect == nil {
		return Handler{}
	}
	return Handler{apply: func(ctx context.Context, tx pgx.Tx, d Delivery) error {
		id, fact, err := decode(d.Message)
		if err != nil {
			return err
		}
		return applyEffect(ctx, tx, d, id, fact, effect)
	}}
}

func HandleOrdered[T any](
	decode func(Delivery) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
) Handler {
	return orderedHandler(decode, effect, &orderedProfile{})
}

type orderedProfile struct {
	access string
	verify Verification
}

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

func orderedHandler[T any](decode func(Delivery) (event.Identity, T, error), effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error, profile *orderedProfile) Handler {
	if decode == nil || effect == nil {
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
		if err := effect(ctx, tx, original, id, fact); err != nil {
			return err
		}
		if profile.verify == nil {
			tag, err := tx.Exec(ctx, `UPDATE app.inbox_revisions SET status='applied'
				WHERE logical_consumer=$1 AND event_id=$2 AND status='pending'`, d.LogicalConsumer, id.ID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return ErrConflict
			}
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
	original, ok := RestoreDelivery(raw, d.LogicalConsumer, d.Stream)
	if !ok || original.Generation != d.Generation {
		return Delivery{}, ErrConflict
	}
	saved, err := event.Parse(original.Message)
	if err != nil || saved != id {
		return Delivery{}, ErrConflict
	}
	return original, nil
}

func (h Handler) Match(ctx context.Context, tx pgx.Tx, d Delivery) (bool, error) {
	if !h.Valid() || !h.Ordered() {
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
	if h.ordered.verify != nil {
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

func RestoreDelivery(raw []byte, logical, stream string) (Delivery, bool) {
	var d Delivery
	if json.Unmarshal(raw, &d) != nil || logical == "" || d.LogicalConsumer != logical ||
		stream == "" || d.Stream != stream || d.Generation == "" || d.Sequence == 0 ||
		d.Sequence > math.MaxInt64 || d.Message.Data == nil {
		return Delivery{}, false
	}
	return d, true
}

func applyEffect[T any](ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, fact T, effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error) error {
	inserted, err := recordReceiptTx(ctx, tx, d, id)
	if err != nil {
		return err
	}
	if inserted {
		return effect(ctx, tx, d, id, fact)
	}
	deliveryLogger(d).InfoContext(ctx, "inbox_duplicate", slog.String("event_id", id.ID))
	return nil
}

func deliveryLogger(d Delivery) *slog.Logger {
	return slog.Default().With(
		slog.String("logical_consumer", d.LogicalConsumer),
		slog.String("stream", d.Stream),
		slog.String("stream_generation", d.Generation),
		slog.Uint64("sequence", d.Sequence))
}

func recordReceiptTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.inbox
        (logical_consumer, event_id, subject, ce_source, ce_type, ce_subject,
        ce_time_raw, ce_dataschema, ce_entityrevision, ce_causationid, payload_sha256,
        stream, stream_generation, stream_sequence)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
        ON CONFLICT (logical_consumer, event_id) DO NOTHING`,
		d.LogicalConsumer, id.ID, id.Subject, id.Source, id.Type, id.Entity,
		id.TimeRaw, id.Schema, id.Revision, id.CausationID, id.SHA256,
		d.Stream, d.Generation, d.Sequence)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	found, err := d.Match(ctx, tx, id)
	if err != nil {
		return false, err
	}
	if !found {
		return false, pgx.ErrNoRows
	}
	return false, nil
}

type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (d Delivery) Match(ctx context.Context, db RowQuerier, id event.Identity) (bool, error) {
	var saved event.Identity
	err := db.QueryRow(ctx, `SELECT event_id::text, subject, ce_source, ce_type, ce_subject,
        ce_time_raw, ce_dataschema, ce_entityrevision, ce_causationid, payload_sha256
        FROM app.inbox WHERE logical_consumer=$1 AND event_id=$2`, d.LogicalConsumer, id.ID).
		Scan(&saved.ID, &saved.Subject, &saved.Source, &saved.Type, &saved.Entity,
			&saved.TimeRaw, &saved.Schema, &saved.Revision, &saved.CausationID, &saved.SHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if saved != id {
		return false, ErrConflict
	}
	return true, nil
}
