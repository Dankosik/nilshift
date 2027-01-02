package audit

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox/consume"
	"example.com/backend/internal/platform/messaging/inbox/runner"
)

func Subscriber() runner.Subscriber {
	return runner.Subscriber{
		Owner: "audit", ServiceName: "audit", Stream: drafted.Destination, Subject: drafted.Subject,
		CheckAccess: CheckAccess,
		Apply: func(logical string) (inbox.Handler, error) {
			return Handler(logical), nil
		},
	}
}

func Handler(logical string) inbox.Handler {
	return inbox.Handle(logical, drafted.Contract.Decode, Record)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, `SELECT bool_and(has_column_privilege('app.audit_entry', col, 'INSERT'))
		FROM unnest(ARRAY['logical_consumer','event_id','draft_id','product_id',
			'quantity','amount_minor','currency','offer_revision']) AS col`)
}

func Record(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, payload *v1.OrderDrafted) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.audit_entry
            (logical_consumer,event_id,draft_id,product_id,quantity,amount_minor,currency,offer_revision)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		d.LogicalConsumer, id.ID, payload.GetDraftId(), payload.GetProductId(),
		payload.GetQuantity(), payload.GetAmountMinor(), payload.GetCurrency(), payload.GetOfferRevision())
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("missing audit entry")
	}
	return err
}
