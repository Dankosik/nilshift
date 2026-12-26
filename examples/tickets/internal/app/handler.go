package app

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/examples/tickets/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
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
	reassign              *web.ActorPolicy[caller]
	current, history      *web.ActorPolicy[caller]
}

func Mount(mux *http.ServeMux, pool *pgxpool.Pool, cfg Config, _ *proc.Scope) (bearerapi.Checks, error) {
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return bearerapi.Checks{}, err
	}
	service := svc.Service{Pool: pool, Inserter: inserter, Accepting: cfg.Accepting}
	policy := func(permission svc.Permission, scopes ...string) *web.ActorPolicy[caller] {
		return &web.ActorPolicy[caller]{
			Scopes: scopes,
			Authorize: func(ctx context.Context) (caller, error) {
				access, ok := identity.Caller(ctx)
				if !ok || !access.HasAllScopes(scopes) {
					return caller{}, svc.ErrForbidden
				}
				actor, err := service.Authorize(ctx, cfg.TenantID, access.Issuer, access.Subject, permission)
				return caller{actor: actor, canDownload: access.HasScope(downloadScope)}, err
			},
			Problem: problem,
		}
	}
	s := &server{
		service: service, maxBytes: cfg.MaxBytes,
		start:    policy(svc.CanExport, ReadScope, "exports.create"),
		read:     policy(svc.CanExport, ReadScope),
		download: policy(svc.CanExport, ReadScope, downloadScope),
		reassign: policy(svc.CanReassign, svc.ReassignScope),
		current:  policy(svc.CanView, "tickets.read"),
		history:  policy(svc.CanViewHistory, "tickets.history.read"),
	}
	routes := api.ServerInterfaceWrapper{Handler: s, ErrorHandlerFunc: web.BindingError}
	routes.Register(web.MustProtect(mux, map[string]web.RoutePolicy{
		api.OperationGetTicket:            s.current.Route(),
		api.OperationGetAssignmentHistory: s.history.Route(),
		api.OperationReassignTicket:       s.reassign.Route(),
		api.OperationStartTicketExport:    s.start.Route(),
		api.OperationGetTicketExport:      s.read.Route(),
		api.OperationDownloadTicketExport: s.download.Route(),
	}))
	return bearerapi.Checks{Schema: service.CheckSchema, Access: service.CheckAccess}, nil
}

func positiveInt64(raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
		return 0, svc.ErrInvalid
	}
	return n, nil
}

func (s *server) ReassignTicket(w http.ResponseWriter, r *http.Request, id api.TicketID, p api.ReassignTicketParams) {
	ticketID, err := positiveInt64(id)
	if err != nil || r.URL.RawQuery != "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	httpcommand.RunJSON(s.reassign, w, r, p.IdempotencyKey, s.maxBytes,
		func(ctx context.Context, c caller, key string, body api.ReassignTicketRequest) (svc.Change, error) {
			revision, err := positiveInt64(body.ExpectedRevision)
			if err != nil {
				return svc.Change{}, err
			}
			change, _, err := s.service.Reassign(ctx, c.actor, key, svc.Reassignment{
				TicketID: ticketID, AssigneeID: body.AssigneeID, ExpectedRevision: revision,
			}, nil)
			return change, err
		}, func(w http.ResponseWriter, change svc.Change) {
			web.JSON(w, http.StatusOK, api.TicketAssignment{
				TicketID: strconv.FormatInt(change.TicketID, 10), AssigneeID: change.AssigneeID, Revision: strconv.FormatInt(change.Revision, 10),
			})
		})
}

func (s *server) StartTicketExport(w http.ResponseWriter, r *http.Request, p api.StartTicketExportParams) {
	if r.URL.RawQuery != "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	httpcommand.RunJSON(s.start, w, r, p.IdempotencyKey, s.maxBytes,
		func(ctx context.Context, c caller, key string, body api.StartTicketExportRequest) (api.AcceptedTicketExport, error) {
			receipt, _, err := s.service.StartExport(ctx, c.actor, key, body)
			return receipt, err
		}, func(w http.ResponseWriter, receipt api.AcceptedTicketExport) {
			w.Header().Set("Location", exportPath+receipt.ExportID)
			w.Header().Set("Retry-After", pollSeconds)
			web.JSON(w, http.StatusAccepted, receipt)
		})
}

func allowRead(w http.ResponseWriter, r *http.Request, id string) bool {
	if !strict.ValidUUID(id) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return false
	}
	return web.NoBody(w, r)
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

func problem(ctx context.Context, w http.ResponseWriter, err error) {
	if pgproblem.Handle(ctx, w, err) {
		return
	}
	switch {
	case errors.Is(err, svc.ErrInvalid):
		web.Problem(w, http.StatusBadRequest)
	case errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrVersionConflict):
		web.VersionConflict(w)
	case errors.Is(err, svc.ErrAssigneeUnchanged):
		web.Conflict(w, "assignee_unchanged", "Ticket already assigned to this employee")
	case errors.Is(err, svc.ErrNotReady), errors.Is(err, svc.ErrUnassigned):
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
}
