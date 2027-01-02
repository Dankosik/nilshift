//go:build integration || keycloak

package bookingrpc

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/tests/integration/booking/internal/svc"
	"example.com/backend/tests/integration/booking/rpc/gen/bookingv1"
)

func NewIntegrationServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, pool *pgxpool.Pool) (func(context.Context) error, error) {
	if cfg.Delivery != nil {
		return nil, proc.ErrRegistration
	}
	if err := svc.Writes().ValidateTimeout(cfg.Server.TimeoutMillis); err != nil {
		return nil, err
	}
	guard, err := delegation.NewServer(trust, cfg.Delegation())
	if err != nil {
		return nil, err
	}
	reservations, err := svc.NewReservations(nil, pool, nil)
	if err != nil {
		return nil, err
	}
	server, err := guard.NewTLSServer(cfg.Server, cfg.TLS, func(g *grpc.Server) {
		bookingv1.RegisterBookingServiceServer(g, NewIntegrationHandler(reservations))
	}, peer.WithReadiness(func(ctx context.Context) bool {
		return reservations.CheckAccess(ctx) == nil
	}))
	if err != nil {
		return nil, err
	}
	if err := reservations.CheckSchema(ctx); err != nil {
		return nil, err
	}
	if err := guard.Ready(ctx); err != nil {
		return nil, err
	}
	if err := reservations.CheckAccess(ctx); err != nil {
		return nil, err
	}
	return server.Serve, nil
}

func NewIntegrationHandler(reservations svc.Reservations) *Handler {
	return &Handler{reservations: reservations}
}
