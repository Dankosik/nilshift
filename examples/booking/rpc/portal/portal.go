package portal

import (
	"context"
	"net/http"
	"time"
	"uuid"

	"example.com/backend/examples/booking/internal/access"
	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	delegatedportal "example.com/backend/internal/platform/delegation/portal"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

func Profile() delegatedportal.Portal[bookingv1.BookingServiceClient] {
	return delegatedportal.Portal[bookingv1.BookingServiceClient]{
		ServiceName: "booking-portal", StartupTimeout: 5 * time.Second, Writes: access.Writes(),
		NewClient: bookingv1.NewBookingServiceClient, Routes: routes,
	}
}

type server struct {
	target        *unary.Target[bookingv1.BookingServiceClient]
	reads, writes *web.ActorPolicy[[]string]
	maxBytes      int64
}

func routes(target *unary.Target[bookingv1.BookingServiceClient], maxBytes int64) (func(web.RegisterRoute), map[string]web.RoutePolicy) {
	s := server{
		target: target, maxBytes: min(maxBytes, 4096),
		reads: unary.Policy(access.ReadScopes()...),
		writes: unary.Rejections{
			AlreadyExists:      func(w http.ResponseWriter) { web.Problem(w, http.StatusConflict) },
			FailedPrecondition: web.IdempotencyPayloadMismatch,
		}.Policy(access.CreateScopes()...),
	}
	routes := api.ServerInterfaceWrapper{Handler: &s, ErrorHandlerFunc: web.BindingError}
	return routes.Register, map[string]web.RoutePolicy{
		api.OperationCreateReservation: s.writes.Route(),
		api.OperationGetReservation:    s.reads.Route(),
	}
}

func (s *server) CreateReservation(w http.ResponseWriter, r *http.Request, p api.CreateReservationParams) {
	httpcommand.RunJSON(s.writes, w, r, p.IdempotencyKey, s.maxBytes, s.create, writeCreated)
}

func (s *server) create(ctx context.Context, scopes []string, key string, req api.CreateReservationJSONRequestBody) (*bookingv1.CreateReservationResponse, error) {
	if req.Room == "" {
		return nil, web.StatusError(http.StatusBadRequest)
	}
	return unary.Write(ctx, s.target, scopes, bookingv1.BookingServiceClient.CreateReservation,
		&bookingv1.CreateReservationRequest{RequestKey: new(key), Room: new(req.Room)},
		func(reply *bookingv1.CreateReservationResponse) bool { return strict.ValidUUID(reply.GetId()) })
}

func writeCreated(w http.ResponseWriter, reply *bookingv1.CreateReservationResponse) {
	w.Header().Set("Location", "/v1/reservations/"+reply.GetId())
	web.JSON(w, http.StatusCreated, api.Created{ID: reply.GetId()})
}

func (s *server) GetReservation(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	scopes, ok := s.reads.RequireActor(w, r)
	if !ok || !web.RequirePathOnly(w, r) {
		return
	}
	raw := r.PathValue("id")
	if id == uuid.Nil() || id.String() != raw {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	reply, err := unary.Read(r.Context(), s.target, scopes, bookingv1.BookingServiceClient.GetReservation,
		&bookingv1.GetReservationRequest{Id: new(raw)},
		func(reply *bookingv1.GetReservationResponse) bool {
			return reply.GetId() == raw && reply.GetRoom() != ""
		})
	if err != nil {
		s.reads.Problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, api.Reservation{ID: reply.GetId(), Room: reply.GetRoom()})
}
