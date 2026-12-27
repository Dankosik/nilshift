package projection

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
)

var amended = event.Binding{
	Subject: "orders.amended.v1", Source: "urn:example:orders",
	Type: "example.orders.amended.v1", Schema: drafted.Schema,
}

func Amended(id string, at time.Time, revision int64, payload *v1.OrderDrafted) (event.Message, error) {
	if revision < 2 || drafted.Validate(payload) != nil {
		return event.Message{}, event.ErrInvalid
	}
	return amended.EncodeProto(id, payload.GetDraftId(), revision, at, payload)
}

func decode(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
	if m.Subject == drafted.Subject {
		return drafted.Decode(m)
	}
	id, p, err := amended.DecodeProto[v1.OrderDrafted](m)
	if err != nil {
		return event.Identity{}, nil, err
	}
	if id.Revision < 2 || id.CausationID != "" || drafted.ValidateSnapshot(id.Entity, p) != nil {
		return event.Identity{}, nil, inbox.ErrInvalid
	}
	return id, p, nil
}

func Subscriber() runner.Subscriber {
	return runner.Subscriber{
		Owner: "snapshots", ServiceName: "snapshot-subscriber", Stream: drafted.Destination,
		Subject: "orders.*.v1", CheckAccess: checkAccess, Apply: Handler,
	}
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.projection','SELECT')
 AND has_table_privilege('app.projection','INSERT')
 AND has_column_privilege('app.projection','revision','UPDATE')
 AND has_column_privilege('app.projection','quantity','UPDATE')
 AND has_column_privilege('app.projection','payload_sha256','UPDATE')`)
}

func Handler(string) (inbox.Handler, error) {
	return inbox.Handle(decode, apply), nil
}

func apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, payload *v1.OrderDrafted) error {
	if d.Stream != drafted.Destination {
		return inbox.ErrInvalid
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.projection AS p
 (logical_consumer,entity,product_id,quantity,revision,payload_sha256) VALUES ($1,$2,$3,$4,$5,$6)
 ON CONFLICT (logical_consumer,entity) DO UPDATE
 SET quantity=excluded.quantity,revision=excluded.revision,payload_sha256=excluded.payload_sha256
 WHERE p.revision<excluded.revision AND p.product_id=excluded.product_id`,
		d.LogicalConsumer, id.Entity, payload.GetProductId(), payload.GetQuantity(), id.Revision, id.SHA256)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var consistent bool
	err = tx.QueryRow(ctx, `SELECT revision>$3 OR (revision=$3 AND payload_sha256=$4)
 FROM app.projection WHERE logical_consumer=$1 AND entity=$2`, d.LogicalConsumer, id.Entity, id.Revision, id.SHA256).Scan(&consistent)
	if err != nil {
		return err
	}
	if !consistent {
		return inbox.ErrConflict
	}
	return nil
}
