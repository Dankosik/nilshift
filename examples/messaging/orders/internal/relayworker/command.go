package relayworker

import (
	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
)

func Relay(register func(*relay.Worker) *jobs.Registry) relay.Setup {
	return relay.Setup{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: obligation.CheckAccess,
		Verify:      obligation.Check,
		Register:    register,
	}
}

func Main(register func(*relay.Worker) *jobs.Registry) {
	Relay(register).Command("examples/messaging/orders/etc/orders-worker.yaml").Main()
}
