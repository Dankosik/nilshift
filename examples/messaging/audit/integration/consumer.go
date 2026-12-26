//go:build integration

package rehearsal

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

func Handler(received func() error, beforeRecord func(context.Context, pgx.Tx) error) inbox.Handler {
	return inbox.Handle(func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
		if err := received(); err != nil {
			return event.Identity{}, nil, err
		}
		return drafted.Decode(m)
	}, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
		if err := beforeRecord(ctx, tx); err != nil {
			return err
		}
		return consumer.Record(ctx, tx, d, id, fact)
	})
}
