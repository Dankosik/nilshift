package main

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/delivery"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/orderedoutbox"
	"example.com/backend/internal/platform/inbox/runner"
)

func apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, metres int64) ([]byte, error) {
	query := `UPDATE app.trips SET metres=metres+$4,revision=$3
		WHERE logical_consumer=$1 AND entity=$2 AND revision=$3-1 RETURNING metres`
	if id.Revision == 1 {
		query = `INSERT INTO app.trips VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING metres`
	}
	var total int64
	err := tx.QueryRow(ctx, query, d.LogicalConsumer, id.Entity, id.Revision, metres).Scan(&total)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, inbox.ErrConflict
	}
	if err != nil {
		return nil, err
	}
	return proto.Marshal(wrapperspb.Int64(total))
}

func verify(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, metres int64) error {
	var valid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.trips
		WHERE logical_consumer=$1 AND entity=$2 AND revision>=$3 AND metres>=$4)`,
		d.LogicalConsumer, id.Entity, id.Revision, metres).Scan(&valid)
	if err == nil && !valid {
		return inbox.ErrConflict
	}
	return err
}

func flow() (inbox.Handler, error) {
	recalculated := event.Binding{Subject: "trips.recalculated.v1", Source: "urn:mileage", Type: "trip.total", Schema: "urn:shipping:distance"}
	return orderedoutbox.New(func(d inbox.Delivery) (event.Identity, int64, error) { return delivery.Decode(d.Message) }, apply, verify, recalculated, "TRIPS")
}

func main() {
	runner.Ordered{Owner: "mileage", ServiceName: "mileage", Stream: "SHIPMENTS", Subject: delivery.Move.Subject,
		CheckAccess: func(ctx context.Context, p *pgxpool.Pool) error {
			return inbox.CheckAccess(ctx, p, `SELECT has_table_privilege('app.trips','INSERT')
			AND has_table_privilege('app.trips','SELECT') AND has_column_privilege('app.trips','metres','UPDATE')
			AND has_column_privilege('app.trips','revision','UPDATE')`)
		},
		BuildHandler: flow,
	}.Main("subscriber.yaml")
}
