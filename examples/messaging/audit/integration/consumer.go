//go:build integration

package rehearsal

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

func Draft(id string, quantity int32) (event.Message, error) {
	return drafted.Encode(id, time.Unix(1700000000, 0), &v1.OrderDrafted{DraftId: "018f6be9-72e8-724f-810a-6181444396ef", ProductId: "c3ea8174-bda8-4d58-a270-8c8fe353628a", Quantity: &quantity, AmountMinor: new(int64(0)), Currency: "USD", OfferRevision: new(int64(7))})
}

func Handler(received func() error, beforeRecord func(context.Context, pgx.Tx) error) inbox.Handler {
	return inbox.Handle("audit.order_drafted", func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
		if err := received(); err != nil {
			return event.Identity{}, nil, err
		}
		return drafted.Contract.Decode(m)
	}, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
		if err := beforeRecord(ctx, tx); err != nil {
			return err
		}
		return consumer.Record(ctx, tx, d, id, fact)
	})
}
