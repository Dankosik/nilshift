package main

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/delivery"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
)

func accumulate(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, metres int64) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.trips (logical_consumer,entity,metres) VALUES ($1,$2,$3)
 ON CONFLICT (logical_consumer,entity) DO UPDATE SET metres=app.trips.metres+excluded.metres`, d.LogicalConsumer, id.Entity, metres)
	return err
}

func main() {
	runner.Subscriber{
		Owner: "mileage", ServiceName: "mileage", Stream: "SHIPMENTS", Subject: delivery.Move.Subject,
		CheckAccess: func(ctx context.Context, p *pgxpool.Pool) error {
			return inbox.CheckAccess(ctx, p, `SELECT has_table_privilege('app.trips','INSERT')
			AND has_table_privilege('app.trips','SELECT') AND has_column_privilege('app.trips','metres','UPDATE')`)
		},
		Apply: func(string) (inbox.Handler, error) { return inbox.Handle(delivery.Decode, accumulate), nil },
	}.Main("subscriber.yaml")
}
