package shipment

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/outboxjob"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/proc"
)

var dispatched = event.Subject("dispatch.shipped.v1")

func Attach(life *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, event.Message) error, error) {
	publish, err := outboxjob.Attach(life, pool, dispatched, "SHIPMENTS")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, msg event.Message) error {
		recorded, err := publish(ctx, tx, msg)
		if err != nil {
			return err
		}
		id, err := event.Parse(msg)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO app.dispatched VALUES ($1,$2,$3,$4)",
			id.Entity, recorded.EventID, recorded.JobID, recorded.Digest[:])
		return err
	}, nil
}

func Verify(ctx context.Context, pool *pgxpool.Pool, pub outbox.Publication) error {
	if pub.Subject != string(dispatched) || pub.Stream != "SHIPMENTS" {
		return outbox.ErrInvalid
	}
	stored, err := outbox.ReadRef(pool.QueryRow(ctx,
		"SELECT event_id::text, job_id, binding FROM app.dispatched WHERE shipment=$1", pub.Entity))
	if err != nil {
		return err
	}
	if stored != pub.Ref {
		return outbox.ErrInvalid
	}
	return nil
}
