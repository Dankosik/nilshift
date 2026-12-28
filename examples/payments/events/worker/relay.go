package worker

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func Relay() relay.Setup {
	return relay.Setup{
		Owner:       paymentstate.Owner,
		ServiceName: "payments-relay",
		CheckAccess: payworker.CheckRelayAccess,
		Verify:      outcome.Publication().Verifier(),
		MaxWorkers:  1,
		Configure: func(r *jobs.Registry, _ *relay.Worker) {
			payworker.DeclareJobsAndScheduleReconciliation(r)
		},
	}
}
