package projection

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/service/configerr"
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

type Store struct {
	pool     *pgxpool.Pool
	inserter *river.Client[pgx.Tx]
}

func New(pool *pgxpool.Pool) (*Store, error) {
	if pool == nil {
		return nil, configerr.ErrAssembly
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool, inserter: client}, nil
}

func (s *Store) Handler() inbox.Handler {
	return inbox.HandleOrdered(decode, s.apply)
}

func (s *Store) apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, payload *v1.OrderDrafted) error {
	query := `UPDATE app.projection SET quantity=$4, revision=$5
		WHERE logical_consumer=$1 AND entity=$2 AND product_id=$3 AND quantity<>$4 AND revision=$5-1`
	if id.Revision == 1 {
		query = `INSERT INTO app.projection (logical_consumer, entity, product_id, quantity, revision)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`
	}
	tag, err := tx.Exec(ctx, query,
		d.LogicalConsumer, id.Entity, payload.GetProductId(), payload.GetQuantity(), id.Revision)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return inbox.ErrConflict
	}
	return s.enqueue(ctx, tx, d, id)
}

func (s *Store) enqueue(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity) error {
	next := uuid.NewV7()
	msg, err := applied.Encode(next.String(), id.Entity, id.Revision, time.Now(), d.Message.Data)
	if err != nil {
		return err
	}
	msg.Header["ce-causationid"] = []string{id.ID}
	pub, err := outbox.Record(ctx, tx, s.inserter, destination, msg)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.projection_changes SET status='applied',
		continuation_id=$3, publication_job_id=$4, publication_binding=$5
		WHERE logical_consumer=$1 AND event_id=$2 AND status='pending'`,
		d.LogicalConsumer, id.ID, pub.EventID, pub.JobID, pub.BindingDigest[:])
	if err == nil && tag.RowsAffected() != 1 {
		return inbox.ErrConflict
	}
	return err
}

func (*Store) Match(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
	id, payload, err := decode(d)
	if err != nil {
		return false, err
	}
	if found, err := d.Match(ctx, tx, id); err != nil || !found {
		return false, err
	}
	var continuation string
	var binding, args []byte
	var jobMatches *bool
	err = tx.QueryRow(ctx, `SELECT c.continuation_id::text, c.publication_binding, j.args, j.kind=$5 AND j.queue=$6
		FROM app.projection_changes c JOIN app.projection p USING (logical_consumer, entity)
		LEFT JOIN app.river_job j ON j.id=c.publication_job_id
		WHERE c.logical_consumer=$1 AND c.event_id=$2 AND c.entity=$3 AND c.revision=$4
		AND c.status='applied' AND p.product_id=$7
		AND (p.revision>c.revision OR (p.revision=c.revision AND p.quantity=$8))`,
		d.LogicalConsumer, id.ID, id.Entity, id.Revision, outbox.Kind, outbox.Queue,
		payload.GetProductId(), payload.GetQuantity()).
		Scan(&continuation, &binding, &args, &jobMatches)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, inbox.ErrConflict
	}
	if err != nil {
		return false, err
	}
	if jobMatches == nil {
		return false, inbox.ErrUncertain
	}
	if !*jobMatches {
		return false, inbox.ErrConflict
	}
	var pub outbox.PublishEventV1
	if json.Unmarshal(args, &pub) != nil {
		return false, inbox.ErrConflict
	}
	digest := pub.BindingDigest()
	if continuation != pub.EventID || !bytes.Equal(binding, digest[:]) {
		return false, inbox.ErrConflict
	}
	return true, nil
}

func (s *Store) Authorize(ctx context.Context, jobID int64, pub outbox.PublishEventV1) error {
	if pub.Destination != destination || pub.Subject != applied.Subject {
		return outbox.ErrInvalid
	}
	var authorized bool
	binding := pub.BindingDigest()
	err := s.pool.QueryRow(ctx, `SELECT publication_binding=$3 FROM app.projection_changes
		WHERE publication_job_id=$1 AND continuation_id=$2 AND status='applied'`,
		jobID, pub.EventID, binding[:]).Scan(&authorized)
	if err == nil && !authorized {
		return outbox.ErrInvalid
	}
	return err
}
