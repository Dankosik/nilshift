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

func appendMove(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, id event.Identity, metres int64) error {
	_, err := tx.Exec(ctx, "INSERT INTO app.moves VALUES ($1,$2)", id.ID, metres)
	return err
}

func main() {
	runner.Subscriber{Owner: "journal", ServiceName: "journal", Stream: "SHIPMENTS", Subject: string(delivery.Move),
		CheckAccess: func(ctx context.Context, p *pgxpool.Pool) error {
			return inbox.CheckAccess(ctx, p, "SELECT has_table_privilege('app.moves','INSERT')")
		},
		Apply: func(string) (inbox.Handler, error) { return inbox.Handle(delivery.Decode, appendMove), nil },
	}.Main("subscriber.yaml")
}
