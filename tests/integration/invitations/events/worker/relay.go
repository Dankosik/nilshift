package worker

import (
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/tests/integration/invitations/events/producer"
)

func Relay() relay.Setup {
	return relay.Setup{
		Owner:       "invitations",
		ServiceName: "invitations-relay",
		Verify:      relay.ContractOnly(producer.Created),
		MaxWorkers:  1,
	}
}
