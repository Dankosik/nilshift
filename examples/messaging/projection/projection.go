package projection

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
)

const amended event.Subject = "orders.amended.v1"

func Amended(id string, at time.Time, revision int64, payload *v1.OrderDrafted) (event.Message, error) {
	if revision < 2 || drafted.Validate(payload) != nil {
		return event.Message{}, event.ErrInvalid
	}
	return amended.EncodeProto(id, payload.GetDraftId(), revision, at, payload)
}

type snapshot struct {
	product  string
	quantity int32
	digest   string
}

func decode(m event.Message) (event.Identity, snapshot, error) {
	subject := amended
	if m.Subject == drafted.Subject {
		subject = drafted.Subject
	}
	id, body, err := subject.Decode(m)
	if err != nil {
		return event.Identity{}, snapshot{}, err
	}
	var p v1.OrderDrafted
	if id.CausationID != "" || (subject == amended && id.Revision < 2) || (subject == drafted.Subject && id.Revision != 1) ||
		proto.Unmarshal(body, &p) != nil || drafted.ValidateSnapshot(id.Entity, &p) != nil {
		return event.Identity{}, snapshot{}, inbox.ErrInvalid
	}
	digest := sha256.Sum256(body)
	return id, snapshot{product: p.GetProductId(), quantity: p.GetQuantity(), digest: hex.EncodeToString(digest[:])}, nil
}

func Subscriber() runner.Subscriber {
	return runner.Subscriber{
		Owner: "snapshots", ServiceName: "snapshot-subscriber", Stream: drafted.Destination,
		Subject: "orders.*.v1", CheckAccess: checkAccess, Apply: runner.Fixed(Handler()),
	}
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return inbox.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.projection','SELECT')
 AND has_table_privilege('app.projection','INSERT')
 AND has_column_privilege('app.projection','revision','UPDATE')
 AND has_column_privilege('app.projection','quantity','UPDATE')
 AND has_column_privilege('app.projection','payload_sha256','UPDATE')`)
}

func Handler() inbox.Handler {
	return inbox.Handle("snapshots.orders", decode, apply)
}

func apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, payload snapshot) error {
	if d.Stream != drafted.Destination {
		return inbox.ErrInvalid
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.projection AS p
 (logical_consumer,entity,product_id,quantity,revision,payload_sha256) VALUES ($1,$2,$3,$4,$5,$6)
 ON CONFLICT (logical_consumer,entity) DO UPDATE
 SET quantity=excluded.quantity,revision=excluded.revision,payload_sha256=excluded.payload_sha256
 WHERE p.revision<excluded.revision AND p.product_id=excluded.product_id`,
		d.LogicalConsumer, id.Entity, payload.product, payload.quantity, id.Revision, payload.digest)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var consistent bool
	err = tx.QueryRow(ctx, `SELECT revision>$3 OR (revision=$3 AND payload_sha256=$4)
 FROM app.projection WHERE logical_consumer=$1 AND entity=$2`, d.LogicalConsumer, id.Entity, id.Revision, payload.digest).Scan(&consistent)
	if err != nil {
		return err
	}
	if !consistent {
		return inbox.ErrConflict
	}
	return nil
}
