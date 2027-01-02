package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/tickets/internal/api"
	"example.com/backend/tests/integration/tickets/internal/export"
)

const StartExportStatus = exportjob.AcceptedStatus

type Actor struct {
	TenantID string
	UserID   string
}

type Intake struct {
	Open, Closed bool
}

type Service struct {
	Pool  *pgxpool.Pool
	start exportjob.Start[export.Filter]
}

func Writes() postgres.WriteBudget {
	b := postgres.DefaultWriteBudget()
	b.Timeout = 2 * time.Second
	return b
}

func (s Service) db() postgres.Operation {
	return Writes().Operation(postgres.Observer{Pool: s.Pool, Message: "tickets postgres", MapError: mapError})
}

func Attach(life *proc.Scope, pool *pgxpool.Pool, intake Intake) (Service, error) {
	s := Service{Pool: pool}
	start, err := exportjob.AttachCommand(life, s.db(), exportjob.Command[export.Filter]{
		Profile: export.Profile(), Operation: "tickets.export.start", Equal: command.EqualValues[export.Filter],
		Observation: command.Observation{LogMessage: "ticket export start", Denied: []error{ErrForbidden, ErrAdmissionClosed}, TimedOut: ErrDependencyTimeout, Unavailable: ErrDependencyUnavailable},
		LockAccess: func(ctx context.Context, tx pgx.Tx, a exportjob.Actor, _ export.Filter) error {
			ok, err := export.LockAccess(ctx, tx, a)
			if err != nil {
				return err
			}
			if !ok {
				return ErrForbidden
			}
			return nil
		},
		AuthorizeReplay: func(ctx context.Context, q idempotency.RowQuerier, a exportjob.Actor, _ export.Filter) error {
			var ok bool
			err := q.QueryRow(ctx, `SELECT active AND can_export FROM app.ticket_members
				WHERE tenant_id=$1 AND user_id=$2`, a.TenantID, a.UserID).Scan(&ok)
			if errors.Is(err, pgx.ErrNoRows) || err == nil && !ok {
				return ErrForbidden
			}
			return err
		},
		Admit: func(_ context.Context, _ pgx.Tx, _ exportjob.Actor, f export.Filter) error {
			status := api.TicketFiltersStatus(f.Filters.Status)
			if status == api.Open && intake.Open || status == api.Closed && intake.Closed {
				return nil
			}
			return ErrAdmissionClosed
		},
	})
	if err != nil {
		return Service{}, err
	}
	s.start = start
	return s, nil
}

func (s Service) StartExport(ctx context.Context, actor Actor, key string, req api.StartTicketExportRequest) (api.AcceptedTicketExport, idempotency.Outcome, error) {
	if !strict.ValidUUID(actor.TenantID) || !strict.ValidUUID(actor.UserID) {
		return api.AcceptedTicketExport{}, "", ErrForbidden
	}
	if !strict.ValidUUID(key) || !req.Format.Valid() || !req.Filters.Status.Valid() {
		return api.AcceptedTicketExport{}, "", ErrInvalid
	}
	if s.start == nil {
		return api.AcceptedTicketExport{}, "", postgres.ErrTarget
	}
	filter := export.Filter{Format: string(req.Format)}
	filter.Filters.Status = string(req.Filters.Status)
	id, outcome, err := s.start(ctx, exportjob.Actor(actor), key, filter)
	return api.AcceptedTicketExport{ExportID: id}, outcome, err
}
