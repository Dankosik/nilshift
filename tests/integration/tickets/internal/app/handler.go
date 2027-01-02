package app

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/tickets/internal/api"
	"example.com/backend/tests/integration/tickets/internal/svc"
)

const (
	ReadScope     = "exports.read"
	downloadScope = "exports.download"
	exportPath    = "/v1/ticket-exports/"
	pollSeconds   = "1"
)

type caller struct {
	actor       svc.Actor
	canDownload bool
}

type server struct {
	service               svc.Service
	maxBytes              int64
	start, read, download *web.ActorPolicy[caller]
}

func Mount(pool *pgxpool.Pool, cfg Config, life *proc.Scope) (bearerapi.API, error) {
	service, err := svc.Attach(life, pool, svc.Intake{Open: cfg.Accepting, Closed: cfg.Accepting})
	if err != nil {
		return bearerapi.API{}, err
	}
	policy := func(scopes ...string) *web.ActorPolicy[caller] {
		return bearer.ActorPolicy(scopes, func(ctx context.Context, access identity.Access) (caller, error) {
			actor, err := service.Authorize(ctx, cfg.TenantID, access.Issuer, access.Subject)
			return caller{actor: actor, canDownload: access.HasScope(downloadScope)}, err
		}, problem)
	}
	s := &server{
		service: service, maxBytes: cfg.MaxBytes,
		start:    policy(ReadScope, "exports.create"),
		read:     policy(ReadScope),
		download: policy(ReadScope, downloadScope),
	}
	routes := web.Routes{Register: api.Register(s), Policies: map[string]web.RoutePolicy{
		api.OperationStartTicketExport:    s.start.Route(),
		api.OperationGetTicketExport:      s.read.Route(),
		api.OperationDownloadTicketExport: s.download.Route(),
	}}
	return bearerapi.API{Routes: []web.Routes{routes}, Schema: service.CheckSchema, Access: service.CheckAccess}, nil
}

func (s *server) StartTicketExport(w http.ResponseWriter, r *http.Request, _ api.StartTicketExportParams) {
	httpcommand.RunJSON(w, r, s.start, s.maxBytes,
		func(ctx context.Context, c caller, key string, body api.StartTicketExportRequest) (api.AcceptedTicketExport, error) {
			receipt, _, err := s.service.StartExport(ctx, c.actor, key, body)
			return receipt, err
		}, func(w http.ResponseWriter, receipt api.AcceptedTicketExport) {
			w.Header().Set("Location", exportPath+receipt.ExportID)
			w.Header().Set("Retry-After", pollSeconds)
			web.JSON(w, svc.StartExportStatus, receipt)
		})
}

func allowRead(w http.ResponseWriter, r *http.Request, id string) bool {
	if !strict.ValidUUID(id) {
		web.Problem(w, http.StatusBadRequest)
		return false
	}
	return web.RequirePathOnly(w, r)
}

func (s *server) GetTicketExport(w http.ResponseWriter, r *http.Request, id api.ExportID) {
	c, ok := s.read.RequireActor(w, r)
	if !ok || !allowRead(w, r, id) {
		return
	}
	status, err := s.service.GetExport(r.Context(), c.actor, id)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	switch status.State {
	case "pending":
		w.Header().Set("Retry-After", pollSeconds)
		web.JSON(w, http.StatusOK, api.PendingTicketExport{Status: api.Pending})
	case "failed":
		web.JSON(w, http.StatusOK, api.FailedTicketExport{Status: api.Failed, FailureCode: status.FailureCode})
	case "succeeded":
		result := api.TicketExportResult{Availability: status.Availability, ExpiresAt: *status.ExpiresAt}
		if c.canDownload && result.Availability == api.FileAvailable {
			result.DownloadPath = new(exportPath + id + "/file")
		}
		web.JSON(w, http.StatusOK, api.SucceededTicketExport{
			Status: api.Succeeded, SnapshotAt: *status.SnapshotAt, FinalizedAt: *status.FinalizedAt, Result: result,
		})
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}

func (s *server) DownloadTicketExport(w http.ResponseWriter, r *http.Request, id api.ExportID) {
	c, ok := s.download.RequireActor(w, r)
	if !ok || !allowRead(w, r, id) {
		return
	}
	data, err := s.service.File(r.Context(), c.actor, id)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="tickets.csv"`)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	_, _ = w.Write(data)
}

var problem = pghttp.Problems(func(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, svc.ErrInvalid):
		web.Problem(w, http.StatusBadRequest)
	case errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrNotReady):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, svc.ErrExpired):
		web.Problem(w, http.StatusGone)
	case errors.Is(err, svc.ErrAdmissionClosed):
		web.Problem(w, http.StatusServiceUnavailable)
	case errors.Is(err, svc.ErrDependencyUnavailable):
		web.DependencyUnavailable(w)
	case errors.Is(err, svc.ErrDependencyTimeout):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.Error(w, err)
	}
})
