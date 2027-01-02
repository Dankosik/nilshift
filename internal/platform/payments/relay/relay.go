// Package paymentrelay configures the JetStream outbox relay runner for
// standard payment settlement events.
package paymentrelay

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/state"
	payworker "example.com/backend/internal/platform/payments/worker"
)

// Runner builds a single-worker relay.Setup for the payments database that
// verifies outbox publications against app.payment_facts and
// app.payment_publications and schedules periodic payment reconciliation.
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
