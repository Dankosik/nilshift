package relay

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripepay/maintenance"
)

func Runner() relay.Setup {
	return relay.Setup{
		Owner:       paymentstate.StripeOwner,
		ServiceName: "payments-stripe-relay",
		CheckAccess: payworker.CheckRelayAccess,
		Verify:      outcome.Authorize,
		MaxWorkers:  1,
		Configure: func(r *jobs.Registry, _ *relay.Worker) {
			maintenance.DeclareJobsAndScheduleReconciliation(r)
		},
	}
}
