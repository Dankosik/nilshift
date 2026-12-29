package bookingrpc

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/pgrpc"
	"example.com/backend/internal/platform/proc"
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

func NewServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, pool *pgxpool.Pool) (func(context.Context) error, error) {
	if err := cfg.Server.Validate(); err != nil {
		return nil, err
	}
	if err := svc.Writes().ValidateTimeout(cfg.Server.TimeoutMillis); err != nil {
		return nil, err
	}
	guard, err := delegation.NewServer(trust, cfg.Delegation())
	if err != nil {
		return nil, err
	}
	if err := guard.Ready(ctx); err != nil {
		return nil, err
	}
	handler := new(Handler)
	var resources *proc.Resources
	var deadline time.Time
	server, err := peer.NewTLSServer(cfg.Server, cfg.TLS, guard.AllowedPeers(), func(g *grpc.Server) {
		bookingv1.RegisterBookingServiceServer(g, handler)
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(func(ctx context.Context) bool {
		return guard.Ready(ctx) == nil && resources.CheckAccess(ctx) == nil
	}), peer.WithDrainSignal(func(end time.Time) { deadline = end; resources.Stop() }))
	if err != nil {
		return nil, err
	}
	resources, err = proc.Assemble(func(extra *proc.Scope) error {
		reservations, err := svc.NewReservations(extra, pool, cfg.Delivery)
		if err != nil {
			return err
		}
		handler.reservations = reservations
		if err := reservations.CheckSchema(ctx); err != nil {
			return err
		}
		return extra.Require(reservations.CheckAccess)
	})
	if err == nil {
		err = resources.CheckAccess(ctx)
	}
	cleanup := func(ctx context.Context, err error) error {
		end := time.Now().Add(time.Second)
		if !deadline.IsZero() && deadline.Before(end) {
			end = deadline
		}
		closeCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), end)
		defer cancel()
		return errors.Join(err, resources.Close(closeCtx))
	}
	if err != nil {
		return nil, cleanup(ctx, err)
	}
	var started atomic.Bool
	return func(ctx context.Context) error {
		if !started.CompareAndSwap(false, true) {
			return proc.ErrRegistration
		}
		err := server.Serve(ctx)
		if errors.Is(err, peer.ErrDrainTimeout) {
			return err
		}
		return cleanup(ctx, err)
	}, nil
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
	id, err := h.reservations.Reserve(ctx, member, key, room)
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
	switch {
	case command.IsOutcomeUnknown(err):
		return pgrpc.OutcomeUnknown()
	case errors.Is(err, svc.ErrRoomDenied):
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrOccupied):
		return status.Error(codes.AlreadyExists, "conflict")
	case errors.Is(err, idempotency.ErrMismatch):
		return status.Error(codes.FailedPrecondition, "idempotency_payload_mismatch")
	}
	return pgrpc.Errors{}.TransactionError(ctx, err)
}
