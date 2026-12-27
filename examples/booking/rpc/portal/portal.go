package portal

import (
	"net/http"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"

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
		ServiceName: "booking-portal", StartupTimeout: 5 * time.Second, Scope: access.ScopeRead, Writes: access.Writes(),
		NewClient: bookingv1.NewBookingServiceClient, Mount: mount,
	}
}

type server struct {
	target        *unary.Target[bookingv1.BookingServiceClient]
	reads, writes *web.ActorPolicy[[]string]
	maxBytes      int64
}

func mount(mux *http.ServeMux, target *unary.Target[bookingv1.BookingServiceClient], maxBytes int64) {
	s := server{target: target, maxBytes: min(maxBytes, 4096), reads: unary.Policy(access.ScopeRead), writes: unary.Policy(access.CreateScopes()...)}
	routes := api.ServerInterfaceWrapper{Handler: &s, ErrorHandlerFunc: web.BindingError}
	web.MustProtect(mux, routes.Register, map[string]web.RoutePolicy{
		api.OperationCreateReservation: s.writes.Route(),
		api.OperationGetReservation:    s.reads.Route(),
	})
}

func (s *server) CreateReservation(w http.ResponseWriter, r *http.Request, p api.CreateReservationParams) {
	scopes, key, ok := httpcommand.Begin(s.writes, w, r, p.IdempotencyKey)
	if !ok {
		return
	}
	var req api.CreateReservationJSONRequestBody
	if !web.Decode(w, r, s.maxBytes, &req) {
		return
	}
	if req.Room == "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	reply, err := unary.Write(r.Context(), s.target, scopes, bookingv1.BookingServiceClient.CreateReservation, &bookingv1.CreateReservationRequest{RequestKey: new(key), Room: new(req.Room)})
	if err != nil {
		switch unary.RPCStageCode(r.Context(), err) {
		case codes.AlreadyExists:
			web.Problem(w, http.StatusConflict)
		case codes.FailedPrecondition:
			web.IdempotencyPayloadMismatch(w)
		default:
			unary.WriteProblem(w, r, err)
		}
		return
	}
	if !strict.ValidUUID(reply.GetId()) {
		web.OutcomeUnknown(w)
		return
	}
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
	reply, err := unary.Read(r.Context(), s.target, scopes, bookingv1.BookingServiceClient.GetReservation, &bookingv1.GetReservationRequest{Id: new(raw)})
	if err != nil {
		unary.WriteProblem(w, r, err)
		return
	}
	if reply.GetId() != raw || reply.GetRoom() == "" {
		web.Problem(w, http.StatusBadGateway)
		return
	}
	web.JSON(w, http.StatusOK, api.Reservation{ID: reply.GetId(), Room: reply.GetRoom()})
}
