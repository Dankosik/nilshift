package relay

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripepay/maintenance"
)

func Runner() relay.Runner {
	return relay.Runner{
		Owner:       paymentstate.StripeOwner,
		ServiceName: "payments-stripe-relay",
		CheckAccess: payworker.CheckRelayAccess,
		Policy:      relay.VerifyRecordedPublication(outcome.Authorize),
		Register: func(w *relay.Worker) *jobs.Registry {
			r := jobs.NewRegistry()

			jobs.Register(r, outbox.Queue, 1, w)
			return maintenance.DeclareJobsAndScheduleReconciliation(r)
		},
	}
}
