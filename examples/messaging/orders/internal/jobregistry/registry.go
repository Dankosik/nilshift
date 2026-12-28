package jobregistry

import (
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

func Local(worker river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, expiry.Queue, 2, worker)
	Declare(r)
	return r
}

func Declare(r *jobs.Registry) {
	jobs.DeclareKind[expiry.DraftExpiryCheck](r, expiry.Queue)
	jobs.DeclareKind[outbox.PublishEvent](r, outbox.Queue)
}
