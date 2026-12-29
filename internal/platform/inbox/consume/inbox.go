package inbox

import (
	"bytes"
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

func (d Delivery) clone() Delivery {
	d.Message.Data = bytes.Clone(d.Message.Data)
	return d
}

type Handler struct {
	consumer string
	validate func(event.Message, event.Identity) error
	apply    func(context.Context, pgx.Tx, Delivery, event.Identity) error
	redrive  func(context.Context, pgx.Tx, Delivery, event.Identity) error
}

func (h Handler) Consumer() string { return h.consumer }

func (h Handler) Valid() bool { return h.apply != nil && h.consumer != "" }

func (h Handler) accepts(d Delivery) bool {
	return h.Valid() && h.consumer == d.LogicalConsumer
}

func (h Handler) ApplyTx(ctx context.Context, tx pgx.Tx, d Delivery) error {
	if !h.accepts(d) {
		return configerr.ErrAssembly
	}
	if tx == nil {
		return ErrAccess
	}
	id, err := event.Parse(d.Message)
	if err != nil {
		return err
	}
	return h.apply(ctx, tx, d.clone(), id)
}

func Handle[T any](consumer string,
	decode func(event.Message) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
) Handler {
	return handle(consumer, decode, effect, nil)
}

func HandleVerified[T any](consumer string,
	decode func(event.Message) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
	verify func(context.Context, pgx.Tx, T) (bool, error),
) Handler {
	if verify == nil {
		return Handler{}
	}
	return handle(consumer, decode, effect, verify)
}

func handle[T any](consumer string,
	decode func(event.Message) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
	verify func(context.Context, pgx.Tx, T) (bool, error),
) Handler {
	if !ValidSubscriptionName(consumer) || decode == nil || effect == nil {
		return Handler{}
	}
	decodeChecked := func(m event.Message, id event.Identity) (T, error) {
		decoded, fact, err := decode(m)
		if err == nil && decoded != id {
			return fact, ErrConflict
		}
		return fact, err
	}
	applyOnce := func(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (T, error) {
		fact, err := decodeChecked(d.Message, id)
		if err != nil {
			return fact, err
		}
		inserted, err := recordReceiptTx(ctx, tx, d, id)
		if err != nil {
			return fact, err
		}
		if !inserted {
			deliveryLogger(d).InfoContext(ctx, "inbox_duplicate", slog.String("event_id", id.ID))
			return fact, nil
		}
		return fact, effect(ctx, tx, d, id, fact)
	}
	return Handler{
		consumer: consumer,
		validate: func(m event.Message, id event.Identity) error {
			_, err := decodeChecked(m, id)
			return err
		},
		apply: func(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
			_, err := applyOnce(ctx, tx, d, id)
			return err
		},
		redrive: func(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
			fact, err := applyOnce(ctx, tx, d, id)
			if err != nil {
				return err
			}
			matched, err := d.Match(ctx, tx, id)
			if err == nil && matched && verify != nil {
				matched, err = verify(ctx, tx, fact)
			}
			if err == nil && !matched {
				return ErrConflict
			}
			return err
		},
	}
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
        (logical_consumer, event_id, subject, entity_id, payload_sha256,
        stream, stream_generation, stream_sequence)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        ON CONFLICT (logical_consumer, event_id) DO NOTHING`,
		d.LogicalConsumer, id.ID, id.Subject, id.Entity, id.DigestHex(),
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
	var same bool
	err := db.QueryRow(ctx, `SELECT subject=$3 AND entity_id=$4 AND payload_sha256=$5
 FROM app.inbox WHERE logical_consumer=$1 AND event_id=$2`, d.LogicalConsumer, id.ID, id.Subject, id.Entity, id.DigestHex()).Scan(&same)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !same {
		return false, ErrConflict
	}
	return true, nil
}
