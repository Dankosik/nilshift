package inbox

import (
	"bytes"
	"context"
	"log/slog"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/service/configerr"
)

type eventHandler interface {
	hasVerifier() bool
	validate(event.Message, event.Identity) error
	applyTx(context.Context, pgx.Tx, Delivery, event.Identity) error
	redriveTx(context.Context, pgx.Tx, Delivery, event.Identity) error
	verifyTx(context.Context, pgx.Tx, Delivery, event.Identity) error
}

// Handler binds a logical consumer name, event decoder, deduplicated
// transactional effect, and optional post-condition verifier. Construct with
// Handle or HandleVerified; the zero value is invalid and fails closed.
type Handler struct {
	_        [0]func()
	consumer string
	impl     eventHandler
}

// Handle builds a deduplicating Handler for consumer that decodes incoming
// messages and runs effect at most once per (consumer, event_id) in the same
// transaction as the app.inbox receipt. Invalid consumer names or nil
// callbacks produce an invalid zero Handler.
func Handle[T any](consumer string,
	decode func(event.Message) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
) Handler {
	return bindHandler(consumer, typedHandler[T]{decode: decode, effect: effect})
}

// HandleVerified builds a Handler like Handle and attaches verify to confirm
// the expected downstream state during Redrive and VerifyTx. A nil verify
// callback produces an invalid zero Handler.
func HandleVerified[T any](consumer string,
	decode func(event.Message) (event.Identity, T, error),
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
	verify func(context.Context, pgx.Tx, T) (bool, error),
) Handler {
	if verify == nil {
		return Handler{}
	}
	return bindHandler(consumer, typedHandler[T]{decode: decode, effect: effect, verify: verify})
}

func bindHandler[T any](consumer string, h typedHandler[T]) Handler {
	if !ValidSubscriptionName(consumer) || h.decode == nil || h.effect == nil {
		return Handler{}
	}
	return Handler{consumer: consumer, impl: h}
}

// Consumer returns the logical consumer name bound to h.
func (h Handler) Consumer() string { return h.consumer }

// Valid reports whether h was constructed with a valid consumer, decoder, and
// effect.
func (h Handler) Valid() bool { return h.impl != nil }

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
	id, err := parseDeliveryTx(tx, d)
	if err != nil {
		return err
	}
	return h.impl.applyTx(ctx, tx, d.clone(), id)
}

// VerifyTx verifies both the app.inbox receipt and the HandleVerified predicate
// for d inside tx. Requires a handler created with HandleVerified.
func (h Handler) VerifyTx(ctx context.Context, tx pgx.Tx, d Delivery) error {
	if !h.Valid() || !h.impl.hasVerifier() {
		return configerr.ErrAssembly
	}
	if h.consumer != d.LogicalConsumer {
		return ErrConflict
	}
	id, err := parseDeliveryTx(tx, d)
	if err != nil {
		return err
	}
	return h.impl.verifyTx(ctx, tx, d, id)
}

// CaptureMissing validates d with h, verifies no receipt exists in app.inbox
// (returning ErrReceiptExists if present), and captures an investigating row in
// app.inbox_quarantine under reason Missing.
func (h Handler) CaptureMissing(ctx context.Context, pool *pgxpool.Pool, d Delivery) (uuid.UUID, error) {
	if !h.accepts(d) {
		return uuid.Nil(), configerr.ErrAssembly
	}
	id, err := event.Parse(d.Message)
	if err != nil {
		return uuid.Nil(), err
	}
	if err := h.impl.validate(d.Message, id); err != nil {
		return uuid.Nil(), err
	}
	var captured quarantineCase
	err = Transact(ctx, pool, func(tx pgx.Tx) error {
		found, err := d.Match(ctx, tx, id)
		if err != nil {
			return err
		}
		if found {
			return ErrReceiptExists
		}
		captured, err = captureQuarantineTx(ctx, tx, d, id.ID, Missing)
		if err != nil {
			return err
		}
		if captured.state != stateInvestigating {
			return ErrQuarantineClosed
		}
		return nil
	})
	if err != nil {
		return uuid.Nil(), err
	}
	return captured.id, nil
}

func parseDeliveryTx(tx pgx.Tx, d Delivery) (event.Identity, error) {
	if isNilHandle(tx) {
		return event.Identity{}, ErrAccess
	}
	return event.Parse(d.Message)
}

type typedHandler[T any] struct {
	decode func(event.Message) (event.Identity, T, error)
	effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error
	verify func(context.Context, pgx.Tx, T) (bool, error)
}

func (h typedHandler[T]) hasVerifier() bool { return h.verify != nil }

func (h typedHandler[T]) decodeChecked(m event.Message, expected event.Identity) (T, error) {
	isolated := event.Message{Subject: m.Subject, Data: bytes.Clone(m.Data)}
	decoded, fact, err := h.decode(isolated)
	if err == nil && decoded != expected {
		var zero T
		return zero, ErrConflict
	}
	return fact, err
}

func (h typedHandler[T]) validate(m event.Message, id event.Identity) error {
	_, err := h.decodeChecked(m, id)
	return err
}

func (h typedHandler[T]) applyOnce(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (T, error) {
	fact, err := h.decodeChecked(d.Message, id)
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
	return fact, h.effect(ctx, tx, d, id, fact)
}

func (h typedHandler[T]) applyTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
	_, err := h.applyOnce(ctx, tx, d, id)
	return err
}

func (h typedHandler[T]) redriveTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
	fact, err := h.applyOnce(ctx, tx, d, id)
	if err != nil {
		return err
	}
	return h.checkDecision(ctx, tx, d, id, fact)
}

func (h typedHandler[T]) verifyTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) error {
	fact, err := h.decodeChecked(d.Message, id)
	if err != nil {
		return err
	}
	return h.checkDecision(ctx, tx, d, id, fact)
}

func (h typedHandler[T]) checkDecision(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, fact T) error {
	if err := requireMatch(d.Match(ctx, tx, id)); err != nil {
		return err
	}
	if h.verify == nil {
		return nil
	}
	return requireMatch(h.verify(ctx, tx, fact))
}

func requireMatch(matched bool, err error) error {
	if err == nil && !matched {
		return ErrConflict
	}
	return err
}
