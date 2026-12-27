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
	"example.com/backend/internal/platform/inbox/orderedoutbox"
	"example.com/backend/internal/platform/inbox/runner"
)

var (
	amended = event.Binding{
		Subject: "orders.amended.v1", Source: "urn:example:orders",
		Type: "example.orders.amended.v1", Schema: drafted.Schema,
	}
	applied = event.Binding{
		Subject: "projection.applied.v1", Source: "urn:example:projection",
		Type: "example.projection.applied.v1", Schema: drafted.Schema,
	}
)

const destination = "PROJECTIONS"

func Amended(id string, at time.Time, revision int64, payload *v1.OrderDrafted) (event.Message, error) {
	if revision < 2 || drafted.Validate(payload) != nil {
		return event.Message{}, event.ErrInvalid
	}
	return amended.EncodeProto(id, payload.GetDraftId(), revision, at, payload)
}

func decode(d inbox.Delivery) (event.Identity, *v1.OrderDrafted, error) {
	if d.Stream != drafted.Destination {
		return event.Identity{}, nil, inbox.ErrInvalid
	}
	if d.Message.Subject == drafted.Subject {
		return drafted.Decode(d.Message)
	}
	id, p, err := amended.DecodeProto[v1.OrderDrafted](d.Message)
	if err != nil {
		return event.Identity{}, nil, err
	}
	if id.Revision < 2 || id.CausationID != "" || drafted.ValidateSnapshot(id.Entity, p) != nil {
		return event.Identity{}, nil, inbox.ErrInvalid
	}
	return id, p, nil
}

var Authorize = orderedoutbox.Authorizer(applied, destination)

func Subscriber() runner.Ordered {
	return runner.Ordered{
		Owner: "projection", ServiceName: "projection-subscriber", Stream: drafted.Destination,
		Subject: "orders.*.v1", CheckAccess: checkAccess, BuildHandler: Handler,
	}
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.projection','SELECT')
		AND has_table_privilege('app.projection','INSERT')
		AND has_column_privilege('app.projection','revision','UPDATE')
		AND has_column_privilege('app.projection','quantity','UPDATE')
		AND has_table_privilege('app.projection_changes','SELECT')
		AND (SELECT bool_and(has_column_privilege('app.projection_changes',col,'INSERT'))
			FROM unnest(ARRAY['logical_consumer','entity','revision','event_id','delivery']) col)
		AND (SELECT bool_and(has_column_privilege('app.projection_changes',col,'UPDATE'))
			FROM unnest(ARRAY['status','continuation_id','publication_job_id','publication_binding']) col)`)
}

func Handler() (inbox.Handler, error) {
	return orderedoutbox.New(decode, apply, verify, applied, destination)
}

func apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, payload *v1.OrderDrafted) ([]byte, error) {
	query := `UPDATE app.projection SET quantity=$4, revision=$5
		WHERE logical_consumer=$1 AND entity=$2 AND product_id=$3 AND quantity<>$4 AND revision=$5-1`
	if id.Revision == 1 {
		query = `INSERT INTO app.projection (logical_consumer, entity, product_id, quantity, revision)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`
	}
	tag, err := tx.Exec(ctx, query,
		d.LogicalConsumer, id.Entity, payload.GetProductId(), payload.GetQuantity(), id.Revision)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, inbox.ErrConflict
	}
	return d.Message.Data, nil
}

func verify(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, payload *v1.OrderDrafted) error {
	var valid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.projection
		WHERE logical_consumer=$1 AND entity=$2 AND product_id=$3
		AND (revision>$4 OR (revision=$4 AND quantity=$5)))`,
		d.LogicalConsumer, id.Entity, payload.GetProductId(), id.Revision, payload.GetQuantity()).Scan(&valid)
	if err == nil && !valid {
		return inbox.ErrConflict
	}
	return err
}
