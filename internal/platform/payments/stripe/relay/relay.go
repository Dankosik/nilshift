// Package striperelay configures the JetStream outbox relay runner for
// test-mode Stripe payment settlement events on the paystripe database.
package striperelay

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/state"
	"example.com/backend/internal/platform/payments/stripe/maintenance"
	payworker "example.com/backend/internal/platform/payments/worker"
)

// Runner builds a single-worker relay.Setup for the test-mode paystripe
// database that verifies outbox publications against app.payment_facts and
// app.payment_publications and schedules Stripe payment reconciliation.
func Runner(publication payworker.Publication) relay.Setup {
	return relay.Setup{
		Owner:       paymentstate.StripeOwner,
		ServiceName: paymentstate.StripeOwner + "-relay",
		CheckAccess: payworker.CheckRelayAccess,
		Verify:      publication.Verifier(),
		MaxWorkers:  1,
		Configure: func(r *jobs.Registry, _ *relay.Worker) {
			maintenance.DeclareJobsAndScheduleReconciliation(r)
		},
	}
}
