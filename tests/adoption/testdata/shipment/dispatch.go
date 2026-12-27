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

var dispatched = event.Binding{Subject: "dispatch.shipped.v1", Source: "urn:dispatch", Type: "shipped", Schema: "urn:dispatch:shipped"}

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
		id, err := dispatched.Parse(msg)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO app.dispatched VALUES ($1,$2,$3,$4)",
			id.Entity, recorded.EventID, recorded.JobID, recorded.BindingDigest[:])
		return err
	}, nil
}

func Verify(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) error {
	_, id, err := pub.BoundMessage(dispatched)
	if err != nil || pub.Destination != "SHIPMENTS" {
		return outbox.ErrInvalid
	}
	stored, err := outbox.ScanRecording(pool.QueryRow(ctx,
		"SELECT event_id::text, job_id, binding FROM app.dispatched WHERE shipment=$1", id.Entity))
	if err != nil {
		return err
	}
	return stored.Match(jobID, pub)
}
