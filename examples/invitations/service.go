package invitations

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailjob"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/strict"
)

type Service struct {
	team    string
	db      postgres.Operation
	enqueue func(context.Context, pgx.Tx, string) error
}

func observer(pool *pgxpool.Pool) postgres.Observer {
	return postgres.Observer{Pool: pool, Message: "invitations", MapError: command.MapError}
}

func Attach(life *proc.Scope, pool *pgxpool.Pool, teamID string, timeoutMillis int64) (*Service, error) {
	if !strict.ValidUUID(teamID) {
		return nil, command.ErrInvalid
	}
	if err := create.Validate(); err != nil {
		return nil, err
	}
	db, err := postgres.DefaultWriteBudget().Bind(timeoutMillis, observer(pool))
	if err != nil {
		return nil, err
	}
	enqueue, err := mailjob.Attach(life, pool, delivery)
	if err != nil {
		return nil, err
	}
	return &Service{team: teamID, db: db, enqueue: enqueue}, nil
}

func delivery(id string, now time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey: "invitation:" + id, SourceKind: "invitation", SourceID: id,
		Template: mail.TemplateRef{Name: "invitation", Version: 1}, SendBy: now.Add(24 * time.Hour),
	}
}
