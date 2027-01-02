package main

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/integration/inventory/events/subscriber"
)

func inventorySubscriber() runner.Subscriber[runner.Config] {
	return runner.Subscriber[runner.Config]{
		Owner:       "inventory",
		ServiceName: "inventory-subscriber",
		ConfigFile:  "tests/integration/inventory/events/cmd/subscriber/subscriber.yaml",
		Stream:      subscriber.Stream,
		Subject:     string(subscriber.PaymentOutcome),
		CheckAccess: subscriber.CheckStockAccess,
		Apply: func(_ context.Context, _ *pgxpool.Pool, cfg runner.Config, _ *proc.Scope) (inbox.Handler, error) {
			return subscriber.NewConsumerApply(cfg.LogicalConsumer)
		},
	}
}

func main() {
	inventorySubscriber().Main()
}
