package paymentrelay

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/paymentstate"
	payworker "example.com/backend/internal/platform/paymentworker"
)

func Runner(publication payworker.Publication) relay.Setup {
	return relay.Setup{
		Owner:       paymentstate.Owner,
		ServiceName: paymentstate.Owner + "-relay",
		CheckAccess: payworker.CheckRelayAccess,
		Verify:      publication.Verifier(),
		MaxWorkers:  1,
		Configure: func(r *jobs.Registry, _ *relay.Worker) {
			payworker.DeclareJobsAndScheduleReconciliation(r)
		},
	}
}
