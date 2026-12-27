package outboxjob

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func Attach(life *proc.Scope, pool *pgxpool.Pool, binding event.Subject, stream string) (func(context.Context, pgx.Tx, event.Message) (outbox.PublicationRef, error), error) {
	if pool == nil {
		return nil, proc.ErrRegistration
	}
	if !binding.Valid() || !outbox.ValidStream(stream) {
		return nil, outbox.ErrInvalid
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	if err := life.Require(func(ctx context.Context) error {
		observer := postgres.Observer{Pool: pool, Message: "outbox producer"}
		return observer.CheckAccess(ctx, "delivery", "SELECT "+enqueue.InsertAccess)
	}); err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, msg event.Message) (outbox.PublicationRef, error) {
		if msg.Subject != string(binding) {
			return outbox.PublicationRef{}, outbox.ErrInvalid
		}
		return outbox.RecordTx(ctx, tx, client, stream, msg)
	}, nil
}
