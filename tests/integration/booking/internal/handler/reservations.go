package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/booking/internal/access"
	"example.com/backend/tests/integration/booking/internal/api"
	"example.com/backend/tests/integration/booking/internal/ownerapi"
	"example.com/backend/tests/integration/booking/internal/svc"
)

type List func(context.Context, svc.Staff, ownerapi.ListReservationsParams) (ownerapi.ReservationPage, error)

type server struct {
	svc              *svc.ServiceContext
	list             List
	requireReadStaff func(http.ResponseWriter, *http.Request) (svc.Staff, bool)
	writes           *web.ActorPolicy[svc.Staff]
}

func Routes(s *svc.ServiceContext, list List) []web.Routes {
	reads := staffPolicy(s, access.ReadScopes())
	srv := &server{
		svc:              s,
		list:             list,
		requireReadStaff: reads.RequireActor,
		writes:           staffPolicy(s, access.CreateScopes()),
	}
	read := reads.Route()
	return []web.Routes{
		{Register: ownerapi.Register(srv), Policies: map[string]web.RoutePolicy{
			ownerapi.OperationListReservations:  read,
			ownerapi.OperationCountReservations: read,
		}},
		{Register: api.Register(srv), Policies: map[string]web.RoutePolicy{
			api.OperationGetReservation:    read,
			api.OperationCreateReservation: srv.writes.Route(),
		}},
	}
}

func (s *server) ListReservations(w http.ResponseWriter, r *http.Request, p ownerapi.ListReservationsParams) {
	member, ok := s.requireRead(w, r)
	if !ok {
		return
	}
	page, err := s.list(r.Context(), member, p)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, page)
}

func staffPolicy(s *svc.ServiceContext, scopes []string) *web.ActorPolicy[svc.Staff] {
	return bearer.ActorPolicy(scopes, func(ctx context.Context, _ identity.Access) (svc.Staff, error) {
		return lookupStaff(ctx, s)
	}, problem)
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
	if !ok || !web.RequirePathOnly(w, r) {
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

func (s *server) CreateReservation(w http.ResponseWriter, r *http.Request, _ api.CreateReservationParams) {
	httpcommand.RunJSON(w, r, s.writes, s.svc.MaxBytes, s.createReservation, writeCreated)
}

func (s *server) createReservation(ctx context.Context, member svc.Staff, key string, req api.CreateReservationJSONRequestBody) (string, error) {
	if req.Room == "" {
		return "", web.StatusError(http.StatusBadRequest)
	}
	return s.svc.Reserve(ctx, member, key, svc.ReserveInput{Room: req.Room})
}

func writeCreated(w http.ResponseWriter, id string) {
	w.Header().Set("Location", "/v1/reservations/"+id)
	web.JSON(w, http.StatusCreated, api.Created{ID: id})
}

var problem = pghttp.Problems(func(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, identity.ErrInvalid):
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, svc.ErrRoomDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrOccupied):
		web.Problem(w, http.StatusConflict)
	default:
		web.Error(w, err)
	}
})
