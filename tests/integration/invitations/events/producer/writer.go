package producer

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/job"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/integration/invitations/events/contract"
	v1 "example.com/backend/tests/integration/invitations/events/internal/gen/events/invitations/v1"
)

var Created = outbox.Route[*v1.InvitationCreated]{Stream: contract.Stream, Contract: contract.CreatedContract}

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, string) error, error) {
	record, err := outboxjob.Attach(extra, pool, Created)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, invitation string) error {
		_, err := record(ctx, tx, event.Occurrence{Entity: invitation, Revision: 1, OccurredAt: time.Now()}, &v1.InvitationCreated{InvitationId: invitation})
		return err
	}, nil
}
