package worker

import (
	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/outbox/relay"
)

func Relay() relay.Runner {
	return relay.Runner{
		Owner:       "invitations",
		ServiceName: "invitations-relay",
		Policy:      relay.BoundEnvelope(contract.Created, contract.Stream),
		Register:    relay.SingleQueue(1),
	}
}
