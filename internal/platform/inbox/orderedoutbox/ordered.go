package orderedoutbox

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/service/configerr"
)

const access = "SELECT " + enqueue.InsertAccess + `
	AND (SELECT bool_and(has_column_privilege('app.inbox_revisions', col, 'UPDATE'))
		FROM unnest(ARRAY['continuation_id','publication_job_id','publication_binding']) AS col)`

func New[T any](
	decode func(inbox.Delivery) (event.Identity, T, error),
	apply func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, T) ([]byte, error),
	verify func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, T) error,
	binding event.Binding, destination string,
) (inbox.Handler, error) {
	if decode == nil || apply == nil || verify == nil || !binding.Valid() || !outbox.ValidDestination(destination) {
		return inbox.Handler{}, configerr.ErrAssembly
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return inbox.Handler{}, err
	}
	complete := func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact T) error {
		data, err := apply(ctx, tx, d, id, fact)
		if err != nil {
			return err
		}
		msg, err := binding.Encode(uuid.NewV7().String(), id.Entity, id.Revision, time.Now(), data)
		if err != nil {
			return err
		}
		msg.Header["ce-causationid"] = []string{id.ID}
		rec, err := outbox.Record(ctx, tx, client, destination, msg)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE app.inbox_revisions SET status='applied',
			continuation_id=$3,publication_job_id=$4,publication_binding=$5
			WHERE logical_consumer=$1 AND event_id=$2 AND status='pending'`,
			d.LogicalConsumer, id.ID, rec.EventID, rec.JobID, rec.BindingDigest[:])
		if err == nil && tag.RowsAffected() != 1 {
			return inbox.ErrConflict
		}
		return err
	}
	check := func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity) error {
		actual, fact, err := decode(d)
		if err != nil {
			return err
		}
		if actual != id {
			return inbox.ErrConflict
		}
		if err := verify(ctx, tx, d, id, fact); err != nil {
			return err
		}
		rec, err := outbox.ScanRecording(tx.QueryRow(ctx, `SELECT continuation_id::text, publication_job_id, publication_binding
			FROM app.inbox_revisions WHERE logical_consumer=$1 AND event_id=$2 AND status='applied'`,
			d.LogicalConsumer, id.ID))
		if err != nil {
			return err
		}
		pub, err := rec.Load(ctx, tx)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return inbox.ErrUncertain
		case errors.Is(err, outbox.ErrInvalid):
			return inbox.ErrConflict
		case err != nil:
			return err
		}
		_, next, err := pub.BoundMessage(binding)
		if err != nil || pub.Destination != destination || next.CausationID != id.ID || next.Entity != id.Entity || next.Revision != id.Revision {
			return inbox.ErrConflict
		}
		return nil
	}
	return inbox.HandleOrderedContinuation(decode, complete, access, check), nil
}

func Authorizer(binding event.Binding, destination string) func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error {
	return func(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) error {
		_, _, err := pub.BoundMessage(binding)
		if err != nil || pub.Destination != destination {
			return outbox.ErrInvalid
		}
		rec, err := outbox.ScanRecording(pool.QueryRow(ctx, `SELECT continuation_id::text, publication_job_id, publication_binding
			FROM app.inbox_revisions WHERE publication_job_id=$1 AND continuation_id=$2 AND status='applied'`,
			jobID, pub.EventID))
		if err != nil {
			return err
		}
		return rec.Match(jobID, pub)
	}
}
