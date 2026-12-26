package svc

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/correlation"
	"example.com/backend/internal/platform/service/strict"
)

const (
	comparisonV1  = 1
	responseV1    = 1
	commitReserve = 550 * time.Millisecond
	WriteReserve  = commitReserve + correlation.CallerReserve
)

type Actor struct {
	TenantID string
	UserID   string
}

type Service struct {
	Pool      *pgxpool.Pool
	Inserter  *river.Client[pgx.Tx]
	Accepting bool
}

func (s Service) db() postgres.Operation {
	return postgres.Operation{
		Pool:                 s.Pool,
		Message:              "tickets postgres",
		MapError:             mapError,
		AcquireTimeout:       50 * time.Millisecond,
		SlowAcquireThreshold: 10 * time.Millisecond,
		CommitReserve:        commitReserve,
	}
}

func (s Service) StartExport(ctx context.Context, actor Actor, key string, req api.StartTicketExportRequest) (api.AcceptedTicketExport, idempotency.Outcome, error) {
	return command.Run(ctx, s.db(), command.Op[api.AcceptedTicketExport]{
		Scope:       idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.UserID, Operation: "tickets.export.start", Key: key},
		Timeout:     2 * time.Second,
		LogMessage:  "ticket export start",
		Denied:      ErrForbidden,
		TimedOut:    ErrDependencyTimeout,
		Unavailable: ErrDependencyUnavailable,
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
			allowed, err := export.LockAccess(ctx, tx, actor.TenantID, actor.UserID)
			if err != nil {
				return api.AcceptedTicketExport{}, idempotency.Receipt{}, err
			}
			if !allowed {
				return api.AcceptedTicketExport{}, idempotency.Receipt{}, ErrForbidden
			}
			accepted := api.AcceptedTicketExport{ExportID: uuid.NewV7().String()}
			receipt, err := encodeReceipt(req, accepted)
			return accepted, receipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, accepted api.AcceptedTicketExport) error {
			if !s.Accepting {
				return ErrAdmissionClosed
			}
			if s.Inserter == nil {
				return postgres.ErrTarget
			}
			inserted, err := s.Inserter.InsertTx(ctx, tx, export.GenerateArgs{ExportID: accepted.ExportID}, &river.InsertOpts{Queue: export.Queue})
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `INSERT INTO app.ticket_exports
				(export_id, tenant_id, user_id, intent_version, format, filter_status, river_job_id)
				VALUES ($1,$2,$3,$4,$5,$6,$7)`,
				accepted.ExportID, actor.TenantID, actor.UserID, comparisonV1, req.Format, req.Filters.Status, inserted.Job.ID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return postgres.ErrTarget
			}
			return nil
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (api.AcceptedTicketExport, error) {
			return replay(ctx, db, actor, saved, req)
		},
	})
}

func encodeReceipt(req api.StartTicketExportRequest, accepted api.AcceptedTicketExport) (idempotency.Receipt, error) {
	intent, err := json.Marshal(req)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	response, err := json.Marshal(accepted)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: comparisonV1, Intent: intent,
		ResponseVersion: responseV1, HTTPStatus: http.StatusAccepted, Response: response,
	}, nil
}

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, req api.StartTicketExportRequest) (api.AcceptedTicketExport, error) {
	var accepted api.AcceptedTicketExport
	if saved.ResponseVersion != responseV1 || saved.HTTPStatus != http.StatusAccepted ||
		json.Unmarshal(saved.Response, &accepted, json.RejectUnknownMembers(true)) != nil || !strict.ValidUUID(accepted.ExportID) {
		return api.AcceptedTicketExport{}, idempotency.ErrUnresolved
	}
	var stored api.StartTicketExportRequest
	var version int
	err := db.QueryRow(ctx, `SELECT e.intent_version, e.format, e.filter_status FROM app.ticket_exports e
		JOIN app.ticket_members m USING (tenant_id, user_id)
		WHERE e.export_id=$1 AND e.tenant_id=$2 AND e.user_id=$3 AND m.active AND m.can_export`,
		accepted.ExportID, actor.TenantID, actor.UserID).Scan(&version, &stored.Format, &stored.Filters.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return api.AcceptedTicketExport{}, ErrForbidden
	}
	if err != nil {
		return api.AcceptedTicketExport{}, err
	}
	var original api.StartTicketExportRequest
	if saved.ComparisonVersion != comparisonV1 || version != comparisonV1 ||
		json.Unmarshal(saved.Intent, &original, json.RejectUnknownMembers(true)) != nil || original != stored {
		return api.AcceptedTicketExport{}, idempotency.ErrUnresolved
	}
	if original != req {
		return api.AcceptedTicketExport{}, idempotency.ErrMismatch
	}
	return accepted, nil
}
