package main

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/delivery"
	"example.com/backend/delivery/mileage"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
)

func accumulate(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, metres int64) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.trips (logical_consumer,entity,metres) VALUES ($1,$2,$3)
 ON CONFLICT (logical_consumer,entity) DO UPDATE SET metres=app.trips.metres+excluded.metres`, d.LogicalConsumer, id.Entity, metres)
	return err
}

func main() {
	runner.Subscriber[runner.Config]{
		Owner: "mileage", ServiceName: "mileage", ConfigFile: "subscriber.yaml", Stream: "SHIPMENTS", Subject: string(delivery.Move),
		CheckAccess: mileage.Trips.CheckAccess,
		Apply:       runner.Fixed[runner.Config](inbox.Handle("mileage", delivery.Decode, accumulate)),
	}.Main()
}
