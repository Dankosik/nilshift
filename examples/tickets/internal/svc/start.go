package svc

import (
	"context"
	"errors"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const (
	comparisonV1      = 1
	StartExportStatus = http.StatusAccepted
)

type Actor struct {
	TenantID string
	UserID   string
}

type Service struct {
	Pool      *pgxpool.Pool
	Submit    exportjob.Submit[export.Filter]
	Accepting bool
}

func Writes() postgres.WriteBudget {
	b := postgres.DefaultWriteBudget()
	b.Timeout = 2 * time.Second
	return b
}

func (s Service) db() postgres.Operation {
	return Writes().Operation(postgres.Observer{Pool: s.Pool, Message: "tickets postgres", MapError: mapError})
}

func (s Service) StartExport(ctx context.Context, actor Actor, key string, req api.StartTicketExportRequest) (api.AcceptedTicketExport, idempotency.Outcome, error) {
	owner := exportjob.Actor(actor)
	return command.Run(ctx, s.db(), command.Op[api.AcceptedTicketExport]{
		Scope:       idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.UserID, Operation: "tickets.export.start", Key: key},
		Observation: command.Observation{LogMessage: "ticket export start", Denied: []error{ErrForbidden, ErrAdmissionClosed}, TimedOut: ErrDependencyTimeout, Unavailable: ErrDependencyUnavailable},
		CheckBeforeLookup: func() error {
			if !strict.ValidUUID(actor.TenantID) || !strict.ValidUUID(actor.UserID) {
				return ErrForbidden
			}
			if !strict.ValidUUID(key) || !req.Format.Valid() || !req.Filters.Status.Valid() {
				return ErrInvalid
			}
			return nil
		},
		PrepareCandidateTx: func(ctx context.Context, tx pgx.Tx) (api.AcceptedTicketExport, idempotency.Receipt, error) {
			allowed, err := export.LockAccess(ctx, tx, owner)
			if err != nil {
				return api.AcceptedTicketExport{}, idempotency.Receipt{}, err
			}
			if !allowed {
				return api.AcceptedTicketExport{}, idempotency.Receipt{}, ErrForbidden
			}
			accepted := api.AcceptedTicketExport{ExportID: uuid.NewV7().String()}
			receipt, err := exportReceipt.Encode(exportRequest(req), accepted)
			return accepted, receipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, accepted api.AcceptedTicketExport) error {
			if !s.Accepting {
				return ErrAdmissionClosed
			}
			if s.Submit == nil {
				return postgres.ErrTarget
			}
			return s.Submit(ctx, tx, accepted.ExportID, owner, export.Filter{
				Format: string(req.Format), Status: string(req.Filters.Status),
			})
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (api.AcceptedTicketExport, error) {
			return replay(ctx, db, actor, saved, req)
		},
	})
}

type exportIntent struct {
	Filters struct {
		Status api.TicketFiltersStatus `json:"status"`
	} `json:"filters"`
	Format api.StartTicketExportRequestFormat `json:"format"`
}

func exportRequest(req api.StartTicketExportRequest) exportIntent {
	var stored exportIntent
	stored.Format = req.Format
	stored.Filters.Status = req.Filters.Status
	return stored
}

var exportReceipt = idempotency.JSON[exportIntent, api.AcceptedTicketExport]{ComparisonVersion: comparisonV1, ResponseVersion: 1, HTTPStatus: StartExportStatus}

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, req api.StartTicketExportRequest) (api.AcceptedTicketExport, error) {
	accepted, err := exportReceipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(accepted.ExportID) {
		return api.AcceptedTicketExport{}, idempotency.ErrUnresolved
	}
	var stored exportIntent
	var version int
	err = db.QueryRow(ctx, `SELECT e.intent_version, e.input->'filter'->>'format', e.input->'filter'->>'status' FROM app.export_runs e
		JOIN app.ticket_members m USING (tenant_id, user_id)
		WHERE e.export_id=$1 AND e.tenant_id=$2 AND e.user_id=$3 AND m.active AND m.can_export`,
		accepted.ExportID, actor.TenantID, actor.UserID).Scan(&version, &stored.Format, &stored.Filters.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return api.AcceptedTicketExport{}, ErrForbidden
	}
	if err != nil {
		return api.AcceptedTicketExport{}, err
	}
	original, err := exportReceipt.DecodeIntent(saved)
	if err != nil || version != comparisonV1 || original != stored || !original.Format.Valid() || !original.Filters.Status.Valid() {
		return api.AcceptedTicketExport{}, idempotency.ErrUnresolved
	}
	if original != exportRequest(req) {
		return api.AcceptedTicketExport{}, idempotency.ErrMismatch
	}
	return accepted, nil
}
