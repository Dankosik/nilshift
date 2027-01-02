package jobregistry

import (
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/tests/messaging/orders/internal/expiry"
)

func Local(worker river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry {
	r := jobs.NewRegistry()
	Declare(r)
	r.SetStopBudget(time.Second, 3*time.Second)
	r.RequireLocalCompletion()
	jobs.RegisterWorker(r, 2, worker)
	return r
}

func Declare(r *jobs.Registry) {
	jobs.Declare[expiry.DraftExpiryCheck](r)
	jobs.Declare[outbox.PublishEvent](r)
}
