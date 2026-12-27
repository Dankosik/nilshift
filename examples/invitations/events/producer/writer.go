package producer

import (
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/outbox/outboxjob"
	"example.com/backend/internal/platform/proc"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, string) error, error) {
	publish, err := outboxjob.Attach(extra, pool, contract.Created, contract.Stream)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, invitation string) error {
		msg, err := contract.EncodeCreated(uuid.NewV7().String(), invitation, time.Now())
		if err != nil {
			return err
		}
		_, err = publish(ctx, tx, msg)
		return err
	}, nil
}
