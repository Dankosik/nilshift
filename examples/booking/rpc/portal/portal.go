package portal

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

const maxPortalBytes = 4096

func OpenTarget(ex *delegation.Exchanger, dest unary.Destination, newClient func(grpc.ClientConnInterface) bookingv1.BookingServiceClient) (*unary.Target[bookingv1.BookingServiceClient], *grpc.ClientConn, error) {
	if err := svc.ValidateWriteTimeout(dest.Peer.TimeoutMillis); err != nil {
		return nil, nil, err
	}
	return unary.Open(ex, dest, newClient)
}

type Config struct {
	Server  service.Server
	TLS     web.TLS
	Profile identity.Profile
	Ready   func(context.Context) bool
}

func Mount(ctx context.Context, cfg Config, trust *identity.Trust, target *unary.Target[bookingv1.BookingServiceClient]) (*web.Server, error) {
	if !target.Valid() {
		return nil, errors.New("booking portal requires a delegated RPC target")
	}
	const reserved = svc.WriteReserve + budget.CallerReserve
	if cfg.Server.TimeoutMillis <= reserved.Milliseconds() {
		return nil, fmt.Errorf("booking portal TimeoutMillis must exceed %d for reservation writes", reserved.Milliseconds())
	}
	auth, err := identity.Bearer(trust, cfg.Profile, svc.ScopeRead)
	if err != nil {
		return nil, err
	}
	limit := min(cfg.Server.MaxBytes, maxPortalBytes)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/reservations", createPortalHandler(limit, target))
	mux.HandleFunc("GET /v1/reservations/{id}", getPortalHandler(target))
	return web.NewWithAuth(
		ctx,
		cfg.Server,
		mux,
		auth,
		func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		web.WithTLS(cfg.TLS),
		web.WithReady(cfg.Ready),
	)
}

func createPortalHandler(limit int64, target *unary.Target[bookingv1.BookingServiceClient]) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		scopes := svc.CreateScopes()
		if !caller.HasAllScopes(scopes) {
			web.Problem(w, http.StatusForbidden)
			return
		}
		if r.URL.RawQuery != "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		key, err := httpcommand.Key(r.Header)
		if err != nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var req api.CreateReservationRequest
		if !web.Decode(w, r, limit, &req) {
			return
		}
		if req.Room == "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		reply, err := unary.Write(r.Context(), target, scopes, bookingv1.BookingServiceClient.CreateReservation,
			&bookingv1.CreateReservationRequest{RequestKey: new(key), Room: new(req.Room)})
		if err != nil {
			if status.Code(err) == codes.AlreadyExists {
				web.Problem(w, http.StatusConflict)
				return
			}
			unary.WriteProblem(w, r, err)
			return
		}
		if !strict.ValidUUID(reply.GetId()) {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		w.Header().Set("Location", "/v1/reservations/"+reply.GetId())
		web.JSON(w, http.StatusCreated, api.Created{ID: reply.GetId()})
	}
}

func getPortalHandler(target *unary.Target[bookingv1.BookingServiceClient]) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		scopes := svc.ReadScopes()
		if !caller.HasAllScopes(scopes) {
			web.Problem(w, http.StatusForbidden)
			return
		}
		if !web.NoBody(w, r) {
			return
		}
		id := r.PathValue("id")
		if !strict.ValidUUID(id) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		reply, err := unary.Read(r.Context(), target, scopes, bookingv1.BookingServiceClient.GetReservation,
			&bookingv1.GetReservationRequest{Id: new(id)})
		if err != nil {
			unary.WriteProblem(w, r, err)
			return
		}
		if reply.GetId() != id || reply.GetRoom() == "" {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		web.JSON(w, http.StatusOK, api.Reservation{ID: reply.GetId(), Room: reply.GetRoom()})
	}
}
