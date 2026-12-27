package maintenance

import (
	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/webhook/ingest"
)

func DeclareJobsAndScheduleReconciliation(r *jobs.Registry) *jobs.Registry {
	jobs.DeclareKind[payenqueue.StripeArgs](r, payenqueue.StripeQueue)
	jobs.DeclareKind[ingest.Args](r, ingest.Queue)
	return payworker.ScheduleReconciliation(r)
}
