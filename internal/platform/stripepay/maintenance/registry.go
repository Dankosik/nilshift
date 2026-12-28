package maintenance

import (
	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/webhook/ingest"
)

func DeclareJobsAndScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.Declare[payenqueue.StripeArgs](r)
	jobs.Declare[ingest.Args](r)
	return payworker.ScheduleReconciliation(r)
}
