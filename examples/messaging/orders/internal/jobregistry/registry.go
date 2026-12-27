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
	return complete(r)
}

func Relay[W river.Worker[outbox.PublishEventV1]](worker W) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, outbox.Queue, 2, worker)
	return complete(r)
}

func complete(r *jobs.Registry) *jobs.Registry {
	jobs.DeclareKind[expiry.DraftExpiryCheck](r, expiry.Queue)
	jobs.DeclareKind[outbox.PublishEventV1](r, outbox.Queue)
	return r
}
