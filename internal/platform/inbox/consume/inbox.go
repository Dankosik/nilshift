package inbox

import (
	"context"
	"errors"
	"log/slog"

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
	apply func(context.Context, pgx.Tx, Delivery) error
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

func HandleStaged[T any](
	decode func(Delivery) (event.Identity, T, error),
	stage func(context.Context, pgx.Tx, Delivery, event.Identity, T) (Delivery, bool, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
) Handler {
	if decode == nil || stage == nil || effect == nil {
		return Handler{}
	}
	return Handler{apply: func(ctx context.Context, tx pgx.Tx, d Delivery) error {
		id, fact, err := decode(d)
		if err != nil {
			return err
		}
		original, ready, err := stage(ctx, tx, d, id, fact)
		if err != nil || !ready {
			return err
		}
		saved, err := event.Parse(original.Message)
		if err != nil || saved != id || original.LogicalConsumer != d.LogicalConsumer {
			return ErrConflict
		}
		return applyEffect(ctx, tx, original, id, fact, effect)
	}}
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
