package worker

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func Relay() relay.Runner {
	return relay.Runner{
		Owner:       paymentstate.Owner,
		ServiceName: "payments-relay",
		CheckAccess: payworker.CheckRelayAccess,
		Policy:      relay.VerifyRecordedPublication(outcome.Authorize),
		Register:    jobregistry.Relay[*relay.Worker],
	}
}
