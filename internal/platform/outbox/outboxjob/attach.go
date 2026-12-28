package outboxjob

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func Attach[P proto.Message](life *proc.Scope, pool *pgxpool.Pool, route outbox.Route[P]) (func(context.Context, pgx.Tx, event.Occurrence, P) (outbox.PublicationRef, error), error) {
	if pool == nil {
		return nil, proc.ErrRegistration
	}
	if !route.Valid() {
		return nil, outbox.ErrInvalid
	}
	db := postgres.Observer{Pool: pool, Message: "outbox producer"}
	client, err := producer.AttachWithAccess(life, db, "delivery", "")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, o event.Occurrence, payload P) (outbox.PublicationRef, error) {
		return route.RecordTx(ctx, tx, client, o, payload)
	}, nil
}
