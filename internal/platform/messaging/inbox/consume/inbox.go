// Package inbox provides a deduplicating transactional JetStream consumer,
// quarantine capture, and atomic redrive backed by app.inbox and
// app.inbox_quarantine.
//
// Subscriber enforces commit-before-ACK: database transactions commit before
// JetStream DoubleAck is sent, permanent failures or exhausted deliveries
// commit to quarantine before Term is sent, and uncertain commits are left
// unacknowledged for broker redelivery.
package inbox

import (
	"bytes"
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	// ErrConflict indicates an event ID was already recorded with a different subject, entity, or payload digest, or failed post-condition verification.
	ErrConflict = errors.New("inbox identity conflict")
	// ErrInvalid aliases event.ErrInvalid for malformed envelopes or payloads.
	ErrInvalid = event.ErrInvalid
	// ErrIncompatible aliases event.ErrUnsupported for unexpected event subjects.
	ErrIncompatible = event.ErrUnsupported
)

// Delivery carries broker coordinates and the raw event.Message for a single
// JetStream delivery attempt.
type Delivery struct {
	LogicalConsumer string        `json:"LogicalConsumer"`
	Stream          string        `json:"Stream"`
	Generation      string        `json:"Generation"`
	Sequence        uint64        `json:"Sequence"`
	Message         event.Message `json:"Message"`
	// Final reports that this attempt reached the consumer's MaxDeliver limit, causing transient failures to quarantine as Exhausted.
	Final bool `json:"Final"`
}

func (d Delivery) clone() Delivery {
	d.Message.Data = bytes.Clone(d.Message.Data)
	return d
}

type action func(context.Context, pgx.Tx, Delivery, event.Identity) error

// Handler binds a logical consumer name, event decoder, deduplicated
// transactional effect, and optional post-condition verifier. Construct with
// Handle or HandleVerified; the zero value is invalid.
type Handler struct {
	consumer string
	validate func(event.Message, event.Identity) error
	apply    action
	redrive  action
	verify   action
}

// Consumer returns the logical consumer name bound to h.
func (h Handler) Consumer() string { return h.consumer }

// Valid reports whether h was constructed with a valid consumer, decoder, and
// effect.
func (h Handler) Valid() bool { return h.apply != nil && h.consumer != "" }

func (h Handler) accepts(d Delivery) bool {
	return h.Valid() && h.consumer == d.LogicalConsumer
}

// ApplyTx decodes d, inserts its receipt in app.inbox inside tx, and invokes
// the effect only when the receipt is newly created. Duplicate deliveries with
// identical identity succeed as a no-op; conflicting digests return ErrConflict.
func (h Handler) ApplyTx(ctx context.Context, tx pgx.Tx, d Delivery) error {
	if !h.accepts(d) {
		return configerr.ErrAssembly
	}
	return d.runTx(ctx, tx, h.apply)
}

// VerifyTx verifies both the app.inbox receipt and the HandleVerified predicate
// for d inside tx. Requires a handler created with HandleVerified.
func (h Handler) VerifyTx(ctx context.Context, tx pgx.Tx, d Delivery) error {
	if h.verify == nil {
		return configerr.ErrAssembly
	}
	if h.consumer != d.LogicalConsumer {
		return ErrConflict
	}
	return d.runTx(ctx, tx, h.verify)
}

func (d Delivery) runTx(ctx context.Context, tx pgx.Tx, run action) error {
	if tx == nil {
		return ErrAccess
	}
	id, err := event.Parse(d.Message)
	if err != nil {
		return err
	}
	return run(ctx, tx, d.clone(), id)
}

// Handle builds a deduplicating Handler for consumer that decodes incoming
// messages and runs effect at most once per (consumer, event_id) in the same
// transaction as the app.inbox receipt.
func Handle[T any](consumer string,
	decode func(event.Message) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
) Handler {
	return actions[T]{decode: decode, effect: effect}.bind(consumer)
}

// HandleVerified builds a Handler like Handle and attaches verify to confirm
// the expected downstream state during Redrive and VerifyTx.
func HandleVerified[T any](consumer string,
	decode func(event.Message) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
	verify func(context.Context, pgx.Tx, T) (bool, error),
) Handler {
	if verify == nil {
		return Handler{}
	}
	return actions[T]{decode: decode, effect: effect, verify: verify}.bind(consumer)
}

type actions[T any] struct {
	decode func(event.Message) (event.Identity, T, error)
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error
	verify func(context.Context, pgx.Tx, T) (bool, error)
}

func (a actions[T]) bind(consumer string) Handler {
	if !ValidSubscriptionName(consumer) || a.decode == nil || a.effect == nil {
		return Handler{}
	}
	h := Handler{
		consumer: consumer,
		validate: func(m event.Message, id event.Identity) error {
			_, err := a.decodeChecked(m, id)
			return err
		},
		apply: func(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
			_, err := a.applyOnce(ctx, tx, d, id)
			return err
		},
		redrive: a.redrive,
	}
	if a.verify != nil {
		h.verify = a.verifyTx
	}
	return h
}

func (a actions[T]) decodeChecked(m event.Message, id event.Identity) (T, error) {
	decoded, fact, err := a.decode(m)
	if err == nil && decoded != id {
		return fact, ErrConflict
	}
	return fact, err
}

func (a actions[T]) applyOnce(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (T, error) {
	fact, err := a.decodeChecked(d.Message, id)
	if err != nil {
		return fact, err
	}
	inserted, err := d.recordReceiptTx(ctx, tx, id)
	if err != nil {
		return fact, err
	}
	if !inserted {
		deliveryLogger(d).InfoContext(ctx, "inbox_duplicate", slog.String("event_id", id.ID))
		return fact, nil
	}
	return fact, a.effect(ctx, tx, d, id, fact)
}

func (a actions[T]) redrive(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
	fact, err := a.applyOnce(ctx, tx, d, id)
	if err != nil {
		return err
	}
	return a.checkDecision(ctx, tx, d, id, fact)
}

func (a actions[T]) verifyTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
	fact, err := a.decodeChecked(d.Message, id)
	if err != nil {
		return err
	}
	return a.checkDecision(ctx, tx, d, id, fact)
}

func (a actions[T]) checkDecision(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, fact T) error {
	if err := requireMatch(d.Match(ctx, tx, id)); err != nil {
		return err
	}
	if a.verify == nil {
		return nil
	}
	return requireMatch(a.verify(ctx, tx, fact))
}

func requireMatch(matched bool, err error) error {
	if err == nil && !matched {
		return ErrConflict
	}
	return err
}

func deliveryLogger(d Delivery) *slog.Logger {
	return slog.Default().With(
		slog.String("logical_consumer", d.LogicalConsumer),
		slog.String("stream", d.Stream),
		slog.String("stream_generation", d.Generation),
		slog.Uint64("sequence", d.Sequence))
}

func (d Delivery) recordReceiptTx(ctx context.Context, tx pgx.Tx, id event.Identity) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.inbox
		(logical_consumer, event_id, subject, entity_id, payload_sha256,
		 stream, stream_generation, stream_sequence)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (logical_consumer, event_id) DO NOTHING`,
		d.LogicalConsumer, id.ID, id.Subject, id.Entity, id.DigestHex(),
		d.Stream, d.Generation, d.Sequence)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	return false, d.checkReceipt(ctx, tx, id)
}

// RowQuerier is the minimal single-row query interface satisfied by pgx.Tx and
// *pgxpool.Pool.
type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Match reports whether an app.inbox receipt exists for (d.LogicalConsumer,
// id.ID) with matching subject, entity, and payload digest. It returns
// (false, nil) if absent and ErrConflict if a different payload was recorded.
func (d Delivery) Match(ctx context.Context, db RowQuerier, id event.Identity) (bool, error) {
	err := d.checkReceipt(ctx, db, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (d Delivery) checkReceipt(ctx context.Context, db RowQuerier, id event.Identity) error {
	var same bool
	err := db.QueryRow(ctx, `SELECT subject=$3 AND entity_id=$4 AND payload_sha256=$5
		FROM app.inbox WHERE logical_consumer=$1 AND event_id=$2`,
		d.LogicalConsumer, id.ID, id.Subject, id.Entity, id.DigestHex()).Scan(&same)
	if err == nil && !same {
		return ErrConflict
	}
	return err
}
