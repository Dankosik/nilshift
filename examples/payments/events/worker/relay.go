package worker

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/internal/platform/outbox/relay"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func Relay() relay.Runner {
	return relay.Runner{
		Owner:       "payments",
		ServiceName: "payments-relay",
		CheckAccess: payworker.CheckEventsMode,
		Register:    jobregistry.Relay[*relay.Worker],
	}
}
