package handler

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/internal/ownerapi"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

var ErrInvalidCursor = errors.New("invalid reservation cursor")

type List func(context.Context, svc.Staff, int, string) (ownerapi.ReservationPage, error)

type server struct {
	svc              *svc.ServiceContext
	list             List
	requireReadStaff func(http.ResponseWriter, *http.Request) (svc.Staff, bool)
	writes           *web.ActorPolicy[svc.Staff]
}

func Mount(mux *http.ServeMux, s *svc.ServiceContext, list List) {
	reads := staffPolicy(s, svc.ReadScopes())
	srv := &server{
		svc:              s,
		list:             list,
		requireReadStaff: reads.RequireActor,
		writes:           staffPolicy(s, svc.CreateScopes()),
	}
	routes := api.ServerInterfaceWrapper{
		Handler:          srv,
		ErrorHandlerFunc: web.BindingError,
	}
	read := reads.Route()
	owner := ownerapi.ServerInterfaceWrapper{Handler: srv, ErrorHandlerFunc: web.BindingError}
	web.MustProtect(mux, owner.Register, map[string]web.RoutePolicy{
		ownerapi.OperationListReservations:  read,
		ownerapi.OperationCountReservations: read,
	})
	web.MustProtect(mux, routes.Register, map[string]web.RoutePolicy{
		api.OperationGetReservation:    read,
		api.OperationCreateReservation: srv.writes.Route(),
	})
}

func (s *server) ListReservations(w http.ResponseWriter, r *http.Request, p ownerapi.ListReservationsParams) {
	member, ok := s.requireRead(w, r)
	if !ok {
		return
	}
	size := 20
	if p.PageSize != nil {
		size = *p.PageSize
	}
	var token string
	if p.PageToken != nil {
		token = *p.PageToken
		if strings.TrimSpace(token) == "" || strings.Contains(token, ",") {
			web.Problem(w, http.StatusBadRequest)
			return
		}
	}
	if size < 1 || size > 100 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	page, err := s.list(r.Context(), member, size, token)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, page)
}

func staffPolicy(s *svc.ServiceContext, scopes []string) *web.ActorPolicy[svc.Staff] {
	return &web.ActorPolicy[svc.Staff]{
		Scopes: scopes,
		Authorize: func(ctx context.Context) (svc.Staff, error) {
			caller, ok := identity.Caller(ctx)
			if !ok {
				return svc.Staff{}, web.StatusError(http.StatusInternalServerError)
			}
			if !caller.HasAllScopes(scopes) {
				return svc.Staff{}, web.StatusError(http.StatusForbidden)
			}
			return lookupStaff(ctx, s)
		},
		Problem: problem,
	}
}

func lookupStaff(ctx context.Context, s *svc.ServiceContext) (svc.Staff, error) {
	id, err := s.Customer(ctx)
	if err != nil {
		return svc.Staff{}, err
	}
	return s.OfficeStaff(ctx, id)
}

func newBrowserReadServer(s *svc.ServiceContext) *server {
	return &server{
		svc: s,
		requireReadStaff: func(w http.ResponseWriter, r *http.Request) (svc.Staff, bool) {
			member, err := lookupStaff(r.Context(), s)
			if err != nil {
				problem(r.Context(), w, err)
				return svc.Staff{}, false
			}
			return member, true
		},
	}
}

func (s *server) requireRead(w http.ResponseWriter, r *http.Request) (svc.Staff, bool) {
	member, ok := s.requireReadStaff(w, r)
	if !ok || !web.NoBody(w, r) {
		return svc.Staff{}, false
	}
	if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return svc.Staff{}, false
	}
	return member, true
}

func GetReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	srv := newBrowserReadServer(s)
	return func(w http.ResponseWriter, r *http.Request) {
		member, ok := srv.requireRead(w, r)
		if !ok {
			return
		}
		id, valid := strict.ParseUUID(r.PathValue("id"))
		if !valid {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		srv.getReservation(w, r, member, id)
	}
}

func (s *server) GetReservation(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	member, ok := s.requireRead(w, r)
	if !ok {
		return
	}
	if id == uuid.Nil() || id.String() != r.PathValue("id") {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	s.getReservation(w, r, member, id)
}

func (s *server) getReservation(w http.ResponseWriter, r *http.Request, member svc.Staff, id uuid.UUID) {
	room, err := s.svc.GetReservation(r.Context(), member, id)
	if errors.Is(err, pgx.ErrNoRows) {
		web.Problem(w, http.StatusNotFound)
		return
	}
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, api.Reservation{ID: id.String(), Room: room})
}

func (s *server) CreateReservation(w http.ResponseWriter, r *http.Request, p api.CreateReservationParams) {
	if r.URL.RawQuery != "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	httpcommand.RunJSON(s.writes, w, r, p.IdempotencyKey, s.svc.MaxBytes, s.createReservation, writeCreated)
}

func (s *server) createReservation(ctx context.Context, member svc.Staff, key string, req api.CreateReservationJSONRequestBody) (string, error) {
	if req.Room == "" {
		return "", web.StatusError(http.StatusBadRequest)
	}
	return s.svc.Reserve(ctx, member, key, req.Room)
}

func writeCreated(w http.ResponseWriter, id string) {
	w.Header().Set("Location", "/v1/reservations/"+id)
	web.JSON(w, http.StatusCreated, api.Created{ID: id})
}

func problem(ctx context.Context, w http.ResponseWriter, err error) {
	if pgproblem.Handle(ctx, w, err) {
		return
	}
	switch {
	case errors.Is(err, ErrInvalidCursor):
		web.InvalidCursor(w)
	case errors.Is(err, identity.ErrInvalid):
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, svc.ErrRoomDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrOccupied):
		web.Problem(w, http.StatusConflict)
	default:
		web.Error(w, err)
	}
}
