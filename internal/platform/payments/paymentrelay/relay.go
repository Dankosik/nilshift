// Package paymentrelay configures the JetStream outbox relay runner for
// standard payment settlement events.
package paymentrelay

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/worker"
)

// Runner builds a single-worker relay.Setup for the payments database that
// verifies outbox publications against app.payment_facts and
// app.payment_publications and schedules periodic payment reconciliation.
func Runner(publication payworker.Publication) relay.Setup {
	return RunnerFor(paymentstate.Owner, publication, payworker.DeclareJobsAndScheduleReconciliation)
}

// RunnerFor builds a single-worker relay.Setup for owner that verifies outbox
// publications against app.payment_facts and app.payment_publications and uses
// declare to register payment River job kinds and periodic reconciliation.
// Invalid owner identities or a nil declare function return a fail-closed zero
// relay.Setup.
func RunnerFor(owner string, publication payworker.Publication, declare func(*jobs.Registry) *jobs.Registry) relay.Setup {
	serviceName := owner + "-relay"
	if !worker.ValidIdentity(owner, serviceName) || declare == nil {
		return relay.Setup{}
	}
	return relay.Setup{
		Owner:       owner,
		ServiceName: serviceName,
		CheckAccess: payworker.CheckRelayAccess,
		Verify:      publication.Verifier(),
		MaxWorkers:  1,
		Configure: func(r *jobs.Registry, _ *relay.Worker) {
			declare(r)
		},
	}
}
