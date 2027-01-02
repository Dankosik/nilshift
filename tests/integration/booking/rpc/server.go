package bookingrpc

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegatedrpc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/pgrpc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/booking/internal/access"
	"example.com/backend/tests/integration/booking/internal/svc"
	"example.com/backend/tests/integration/booking/rpc/gen/bookingv1"
)

type Delivery = svc.Delivery

type ServerConfig struct {
	Server   service.Server
	TLS      peer.TLS
	Audience string
	Peers    map[string]delegation.PeerPolicy
	Delivery *Delivery
}

type Handler struct {
	bookingv1.UnimplementedBookingServiceServer
	reservations svc.Reservations
}

func (cfg ServerConfig) Delegation() delegation.ServerConfig {
	return delegation.ServerConfig{
		Audience: cfg.Audience,
		Peers:    cfg.Peers,
		Scopes: map[string][]string{
			bookingv1.BookingService_CreateReservation_FullMethodName: access.CreateScopes(),
			bookingv1.BookingService_GetReservation_FullMethodName:    access.ReadScopes(),
		},
	}
}

func (cfg ServerConfig) Run(ctx context.Context, db postgres.Config, trust identity.TrustSource) error {
	guard := cfg.Delegation()
	server := delegatedrpc.Config{
		Server: cfg.Server, TLS: cfg.TLS, Postgres: db,
		Trust: trust, Audience: guard.Audience,
	}
	opts := delegatedrpc.Options{
		Name: "booking", Writes: svc.Writes(), Peers: guard.Peers, Scopes: guard.Scopes,
		Preflight: func(ctx context.Context, pool *pgxpool.Pool) error {
			return (svc.Reservations{Pool: pool}).CheckSchema(ctx)
		},
	}
	ready := func(ctx context.Context, pool *pgxpool.Pool) error {
		return (svc.Reservations{Pool: pool}).CheckAccess(ctx)
	}
	return delegatedrpc.Run(ctx, server, opts, ready, func(pool *pgxpool.Pool, life *proc.Scope) (func(*grpc.Server), error) {
		reservations, err := svc.NewReservations(life, pool, cfg.Delivery)
		if err != nil {
			return nil, err
		}
		handler := &Handler{reservations: reservations}
		return func(g *grpc.Server) {
			bookingv1.RegisterBookingServiceServer(g, handler)
		}, nil
	})
}

func (h *Handler) authorizeStaff(ctx context.Context, write bool) (svc.Staff, error) {
	if h == nil || h.reservations.Pool == nil {
		if write {
			peer.MarkUncommitted(ctx)
		}
		return svc.Staff{}, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		if write {
			peer.MarkUncommitted(ctx)
		}
		return svc.Staff{}, status.Error(codes.Internal, "internal")
	}
	deny := func() (svc.Staff, error) {
		return svc.Staff{}, status.Error(codes.PermissionDenied, "forbidden")
	}
	authError := pgrpc.Errors{}.ReadError
	if write {
		authError = rpcError
	}
	customerID, err := svc.CustomerID(ctx, h.reservations.Pool, d.Access.Issuer, d.Access.Subject)
	if errors.Is(err, pgx.ErrNoRows) {
		return deny()
	}
	if err != nil {
		return svc.Staff{}, authError(ctx, err)
	}
	member, err := h.reservations.OfficeStaff(ctx, customerID)
	if errors.Is(err, pgx.ErrNoRows) {
		return deny()
	}
	if err != nil {
		return svc.Staff{}, authError(ctx, err)
	}
	return member, nil
}

func (h *Handler) CreateReservation(ctx context.Context, req *bookingv1.CreateReservationRequest) (*bookingv1.CreateReservationResponse, error) {
	member, err := h.authorizeStaff(ctx, true)
	if err != nil {
		return nil, err
	}
	key := req.GetRequestKey()
	room := req.GetRoom()
	if !strict.ValidUUID(key) || room == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	id, err := h.reservations.Reserve(ctx, member, key, svc.ReserveInput{Room: room})
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	return &bookingv1.CreateReservationResponse{Id: new(id)}, nil
}

func (h *Handler) GetReservation(ctx context.Context, req *bookingv1.GetReservationRequest) (*bookingv1.GetReservationResponse, error) {
	member, err := h.authorizeStaff(ctx, false)
	if err != nil {
		return nil, err
	}
	rawID := req.GetId()
	id, ok := strict.ParseUUID(rawID)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	room, err := h.reservations.GetReservation(ctx, member, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "not_found")
	}
	if err != nil {
		return nil, pgrpc.Errors{}.ReadError(ctx, err)
	}
	return &bookingv1.GetReservationResponse{Id: new(rawID), Room: new(room)}, nil
}

func rpcError(ctx context.Context, err error) error {
	return pgrpc.Errors{}.TransactionError(ctx, err, func(cause error) error {
		switch {
		case errors.Is(cause, svc.ErrRoomDenied):
			return status.Error(codes.PermissionDenied, "forbidden")
		case errors.Is(cause, svc.ErrOccupied):
			return status.Error(codes.AlreadyExists, "conflict")
		case errors.Is(cause, idempotency.ErrMismatch):
			return status.Error(codes.FailedPrecondition, "idempotency_payload_mismatch")
		}
		return nil
	})
}
