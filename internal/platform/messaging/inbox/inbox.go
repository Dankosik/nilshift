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
	"reflect"
	"strings"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/messaging/event"
)

const (
	insertReceiptSQL = `INSERT INTO app.inbox
		(logical_consumer, event_id, subject, entity_id, payload_sha256,
		 stream, stream_generation, stream_sequence)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (logical_consumer, event_id) DO NOTHING`

	checkReceiptSQL = `SELECT subject=$3 AND entity_id=$4 AND payload_sha256=$5
		FROM app.inbox
		WHERE logical_consumer=$1 AND event_id=$2`
)

// ValidSubscriptionName reports whether name is non-empty and has no leading or
// trailing whitespace.
func ValidSubscriptionName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name
}

// Delivery carries broker coordinates and the raw event.Message for a single
// JetStream delivery attempt.
type Delivery struct {
	LogicalConsumer string
	Stream          string
	Generation      string
	Sequence        uint64
	Message         event.Message
	// Final reports that this attempt reached the consumer's MaxDeliver limit,
	// causing transient failures to quarantine as Exhausted.
	Final bool
}

func (d Delivery) clone() Delivery {
	d.Message.Data = bytes.Clone(d.Message.Data)
	return d
}

// RowQuerier is the minimal single-row query interface satisfied by pgx.Tx and
// *pgxpool.Pool.
type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Match reports whether an app.inbox receipt exists for (d.LogicalConsumer,
// id.ID) with matching subject, entity, and payload digest. It returns
// (false, nil) if absent, ErrAccess if db is nil, and ErrConflict if a
// different payload was recorded under the same event ID.
func (d Delivery) Match(ctx context.Context, db RowQuerier, id event.Identity) (bool, error) {
	if isNilHandle(db) {
		return false, ErrAccess
	}
	err := checkReceipt(ctx, db, d.LogicalConsumer, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func isNilHandle(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func recordReceiptTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (bool, error) {
	tag, err := tx.Exec(ctx, insertReceiptSQL,
		d.LogicalConsumer, id.ID, id.Subject, id.Entity, id.DigestHex(),
		d.Stream, d.Generation, d.Sequence,
	)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	return false, checkReceipt(ctx, tx, d.LogicalConsumer, id)
}

func checkReceipt(ctx context.Context, db RowQuerier, logicalConsumer string, id event.Identity) error {
	var same bool
	err := db.QueryRow(ctx, checkReceiptSQL,
		logicalConsumer, id.ID, id.Subject, id.Entity, id.DigestHex(),
	).Scan(&same)
	if err == nil && !same {
		return ErrConflict
	}
	return err
}

func deliveryLogger(d Delivery) *slog.Logger {
	return slog.Default().With(
		slog.String("logical_consumer", d.LogicalConsumer),
		slog.String("stream", d.Stream),
		slog.String("stream_generation", d.Generation),
		slog.Uint64("sequence", d.Sequence),
	)
}
