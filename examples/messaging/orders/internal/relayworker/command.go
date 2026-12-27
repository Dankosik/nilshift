package relayworker

import (
	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
)

const ConfigFile = "examples/messaging/orders/etc/orders-worker.yaml"

func Relay() relay.Setup {
	return relay.Setup{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: obligation.CheckAccess,
		Verify:      relay.Bound(obligation.Drafted, obligation.Lookup),
		MaxWorkers:  2,
		Configure:   func(r *jobs.Registry, _ *relay.Worker) { jobregistry.Declare(r) },
	}
}
