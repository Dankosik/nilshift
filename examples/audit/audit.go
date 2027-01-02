package audit

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func Subscriber() runner.Subscriber[runner.Config] {
	return runner.Subscriber[runner.Config]{
		Owner: "audit", ServiceName: "audit", Stream: drafted.Destination, Subject: drafted.Subject,
		CheckAccess: CheckAccess,
		Apply: func(_ context.Context, _ *pgxpool.Pool, cfg runner.Config, _ *proc.Scope) (inbox.Handler, error) {
			return Handler(cfg.LogicalConsumer), nil
		},
	}
}

func Handler(logical string) inbox.Handler {
	return inbox.Handle(logical, drafted.Contract.Decode, Record)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	err := postgres.TableAccess{
		Table: "app.audit_entry",
		InsertColumns: []string{
			"logical_consumer", "event_id", "draft_id", "product_id",
			"quantity", "amount_minor", "currency", "offer_revision",
		},
	}.CheckAccess(ctx, pool)
	if postgres.IsAccessDenied(err) {
		return inbox.ErrAccess
	}
	return err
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
