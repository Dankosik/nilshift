package worker

import (
	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/internal/platform/outbox/relay"
)

func Relay() relay.Setup {
	return relay.Setup{
		Owner:       "invitations",
		ServiceName: "invitations-relay",
		Verify:      relay.Validate(producer.Created),
		MaxWorkers:  1,
	}
}
