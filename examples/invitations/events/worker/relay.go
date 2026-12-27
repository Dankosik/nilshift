package worker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
)

func Relay() relay.Setup {
	return relay.Setup{
		Owner:       "invitations",
		ServiceName: "invitations-relay",
		Verify: func(_ context.Context, _ *pgxpool.Pool, pub outbox.Publication) error {
			if pub.Stream != contract.Stream || contract.ValidateCreated(pub.Identity, pub.Payload) != nil {
				return outbox.ErrInvalid
			}
			return nil
		},
		Register: func(w *relay.Worker) *jobs.Registry {
			r := jobs.NewRegistry()
			jobs.Register(r, outbox.Queue, 1, w)
			return r
		},
	}
}
