package relayworker

import (
	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
)

func Relay(register func(*relay.Worker) *jobs.Registry) relay.Runner {
	return relay.Runner{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: obligation.CheckAccess,
		Policy:      relay.VerifyRecordedPublication(obligation.Check),
		Register:    register,
	}
}

func Main(register func(*relay.Worker) *jobs.Registry) {
	Relay(register).Main("examples/messaging/orders/etc/orders-worker.yaml")
}
