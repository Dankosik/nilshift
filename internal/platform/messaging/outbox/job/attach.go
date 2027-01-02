// Package outboxjob attaches a River-backed transactional outbox recorder to a
// process scope.
package outboxjob

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

// Attach validates route, registers River producer checks on life, and returns
// a function that records typed outbox publications inside a caller-owned
// transaction.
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
