package striperelay

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripepay/maintenance"
)

func Runner(publication payworker.Publication) relay.Setup {
	return relay.Setup{
		Owner:       paymentstate.StripeOwner,
		ServiceName: paymentstate.StripeOwner + "-relay",
		CheckAccess: payworker.CheckRelayAccess,
		Verify:      publication.Verifier(),
		Register: func(w *relay.Worker) *jobs.Registry {
			r := jobs.NewRegistry()
			jobs.Register(r, outbox.Queue, 1, w)
			return maintenance.DeclareJobsAndScheduleReconciliation(r)
		},
	}
}
