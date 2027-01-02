package main

import (
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/tests/integration/inventory/events/subscriber"
)

func inventorySubscriber() runner.Subscriber {
	return runner.Subscriber{
		Owner:       "inventory",
		ServiceName: "inventory-subscriber",
		Stream:      subscriber.Stream,
		Subject:     string(subscriber.PaymentOutcome),
		CheckAccess: subscriber.CheckStockAccess,
		Apply:       subscriber.NewConsumerApply,
	}
}

func main() {
	inventorySubscriber().Main("tests/integration/inventory/events/cmd/subscriber/subscriber.yaml")
}
