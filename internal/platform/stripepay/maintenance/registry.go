package maintenance

import (
	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/webhook/ingest"
)

func Complete(r *jobs.Registry) *jobs.Registry {
	jobs.Know[payenqueue.StripeArgs](r, payenqueue.StripeQueue)
	jobs.Know[ingest.Args](r, ingest.Queue)
	return payworker.CompleteReconciliation(r)
}
