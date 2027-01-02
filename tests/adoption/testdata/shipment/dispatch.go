package shipment

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/job"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/internal/platform/proc"
)

var dispatched = outbox.Route[*wrapperspb.Int64Value]{
	Stream: "SHIPMENTS",
	Contract: event.Proto("dispatch.shipped.v1", func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
		return o.Revision == 1 && p.GetValue() > 0
	}),
}

func Attach(life *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, string, int64) error, error) {
	record, err := outboxjob.Attach(life, pool, dispatched)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, shipment string, parcels int64) error {
		o := event.Occurrence{Entity: shipment, Revision: 1, OccurredAt: time.Now()}
		recorded, err := record(ctx, tx, o, &wrapperspb.Int64Value{Value: parcels})
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO app.dispatched VALUES ($1,$2,$3,$4)",
			shipment, recorded.EventID, recorded.JobID, recorded.Digest[:])
		return err
	}, nil
}

func lookup(ctx context.Context, pool *pgxpool.Pool, id event.Identity) pgx.Row {
	return pool.QueryRow(ctx, "SELECT event_id::text, job_id, binding FROM app.dispatched WHERE shipment=$1", id.Entity)
}
