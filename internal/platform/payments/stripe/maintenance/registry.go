// Package maintenance declares River job kinds and periodic reconciliation
// schedules shared by test-mode Stripe payment workers and relays.
package maintenance

import (
	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/payments/job"
	payworker "example.com/backend/internal/platform/payments/worker"
	"example.com/backend/internal/platform/webhook/ingest"
)

// DeclareJobsAndScheduleReconciliation declares payenqueue.StripeArgs and
// ingest.Args on r and schedules periodic payment reconciliation every minute.
func DeclareJobsAndScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.Declare[payenqueue.StripeArgs](r)
	jobs.Declare[ingest.Args](r)
	return payworker.ScheduleReconciliation(r)
}
