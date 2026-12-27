package inbox

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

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
	applyAndMarkTx := func(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, fact T) error {
		if err := effect(ctx, tx, d, id, fact); err != nil {
			return err
		}
		return markAppliedTx(ctx, tx, d, id, nil)
	}
	return orderedHandler(decode, applyAndMarkTx, &orderedProfile{})
}

type orderedProfile struct {
	access               string
	verifyContinuationTx Verification
}

func (p orderedProfile) hasContinuation() bool { return p.verifyContinuationTx != nil }

func (h Handler) Ordered() bool { return h.ordered != nil }

func HandleOrderedContinuation[T any](
	decode func(Delivery) (event.Identity, T, error),
	applyAndMarkWithContinuationTx func(context.Context, pgx.Tx, Delivery, event.Identity, T) error,
	access string, verifyContinuationTx Verification,
) Handler {
	if verifyContinuationTx == nil || access == "" {
		return Handler{}
	}
	return orderedHandler(decode, applyAndMarkWithContinuationTx, &orderedProfile{access: access, verifyContinuationTx: verifyContinuationTx})
}

type Continuation struct {
	EventID       string
	JobID         int64
	BindingDigest [32]byte
}

func MarkContinuationAppliedTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, continuation Continuation) error {
	return markAppliedTx(ctx, tx, d, id, &continuation)
}

func markAppliedTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, continuation *Continuation) error {
	const update = `UPDATE app.inbox_revisions SET status='applied'`
	const wherePending = ` WHERE logical_consumer=$1 AND event_id=$2 AND status='pending'`
	var tag pgconn.CommandTag
	var err error
	if continuation == nil {
		tag, err = tx.Exec(ctx, update+wherePending, d.LogicalConsumer, id.ID)
	} else {
		tag, err = tx.Exec(ctx, update+`, continuation_id=$3,publication_job_id=$4,publication_binding=$5`+wherePending,
			d.LogicalConsumer, id.ID, continuation.EventID, continuation.JobID, continuation.BindingDigest[:])
	}
	if err == nil && tag.RowsAffected() != 1 {
		return ErrConflict
	}
	return err
}

func orderedHandler[T any](decode func(Delivery) (event.Identity, T, error), applyAndMarkTx func(context.Context, pgx.Tx, Delivery, event.Identity, T) error, profile *orderedProfile) Handler {
	if decode == nil || applyAndMarkTx == nil {
		return Handler{}
	}
	return Handler{ordered: profile, apply: func(ctx context.Context, tx pgx.Tx, incoming Delivery) error {
		id, incomingFact, err := decode(incoming)
		if err != nil {
			return err
		}
		retained, ready, err := retainRevision(ctx, tx, incoming, id)
		if err != nil || !ready {
			return err
		}
		if _, err := lockAndMatchQuarantine(ctx, tx, retained); err != nil {
			return err
		}
		inserted, err := recordReceiptTx(ctx, tx, retained, id)
		if err != nil {
			return err
		}
		if !inserted {
			return ErrConflict
		}
		if err := applyAndMarkTx(ctx, tx, retained, id, incomingFact); err != nil {
			return err
		}
		return checkApplied(ctx, tx, retained, id)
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
	_, err = retainedDelivery(raw, d, id)
	return err
}

func retainedDelivery(raw []byte, expected Delivery, id event.Identity) (Delivery, error) {
	retained, saved, ok := restoreDelivery(raw, expected.subscriptionKey())
	if !ok || saved != id {
		return Delivery{}, ErrConflict
	}
	return retained, nil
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
		return h.ordered.verifyContinuationTx(ctx, tx, d, id)
	}
	return nil
}

func retainRevision(ctx context.Context, tx pgx.Tx, incoming Delivery, id event.Identity) (Delivery, bool, error) {
	if id.Revision < 1 || id.Entity == "" {
		return Delivery{}, false, ErrInvalid
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.inbox_revisions
		(logical_consumer, event_id, entity, revision, delivery)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, incoming.LogicalConsumer, id.ID, id.Entity, id.Revision, incoming)
	if err != nil {
		return Delivery{}, false, err
	}
	var raw []byte
	var status string
	var ready bool
	err = tx.QueryRow(ctx, `SELECT delivery, status, ready FROM app.inbox_revisions
		WHERE logical_consumer=$1 AND event_id=$2 AND entity=$3 AND revision=$4 FOR UPDATE`,
		incoming.LogicalConsumer, id.ID, id.Entity, id.Revision).Scan(&raw, &status, &ready)
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, false, ErrConflict
	}
	if err != nil {
		return Delivery{}, false, err
	}
	retained, err := retainedDelivery(raw, incoming, id)
	if err != nil {
		return Delivery{}, false, err
	}
	if status == "pending" && ready {
		return retained, true, nil
	}
	applied := status == "applied"
	if status != "pending" && !applied {
		return Delivery{}, false, ErrConflict
	}
	found, err := incoming.Match(ctx, tx, id)
	if err != nil {
		return Delivery{}, false, err
	}
	if found != applied {
		return Delivery{}, false, ErrConflict
	}
	return Delivery{}, false, nil
}

func restoreDelivery(raw []byte, expected subscriptionKey) (Delivery, event.Identity, bool) {
	var d Delivery
	if json.Unmarshal(raw, &d) != nil || expected.logicalConsumer == "" || expected.stream == "" ||
		expected.generation == "" || d.subscriptionKey() != expected || d.Sequence == 0 ||
		d.Sequence > math.MaxInt64 || d.Message.Data == nil {
		return Delivery{}, event.Identity{}, false
	}
	id, err := event.Parse(d.Message)
	if err != nil {
		return Delivery{}, event.Identity{}, false
	}
	return d, id, true
}
