package main

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/delivery"
	"example.com/backend/delivery/journal"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
)

func appendMove(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, id event.Identity, metres int64) error {
	_, err := tx.Exec(ctx, "INSERT INTO app.moves VALUES ($1,$2)", id.ID, metres)
	return err
}

func main() {
	runner.Subscriber[runner.Config]{Owner: "journal", ServiceName: "journal", ConfigFile: "subscriber.yaml", Stream: "SHIPMENTS", Subject: string(delivery.Move),
		CheckAccess: journal.Moves.CheckAccess,
		Apply:       runner.Fixed[runner.Config](inbox.Handle("journal", delivery.Decode, appendMove)),
	}.Main()
}
