package jobregistry

import (
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

func Local(worker river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry {
	r := plan()
	jobs.RegisterWorker(r, 2, worker)
	return r
}

func Relay[W river.Worker[outbox.PublishEvent]](worker W) *jobs.Registry {
	r := plan()
	jobs.RegisterWorker(r, 2, worker)
	return r
}

func plan() *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Declare[expiry.DraftExpiryCheck](r)
	jobs.Declare[outbox.PublishEvent](r)
	return r
}
