package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/examples/booking/jobs/producer"
	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, os.Args[1], os.Args[2]); err != nil {
		panic(err)
	}
}

func serve(ctx context.Context, configFile, addr string) (err error) {
	cfg, err := service.Load[bearerapi.Config](configFile)
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "booking", cfg.Postgres)
	if err != nil {
		return err
	}
	defer func() {
		if errors.Is(err, peer.ErrDrainTimeout) || errors.Is(err, proc.ErrDrain) || errors.Is(err, proc.ErrCleanupTimeout) {
			return
		}
		clean, done := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer done()
		err = errors.Join(err, postgres.ClosePool(clean, pool))
	}()
	trust, err := identity.OpenTrust(cfg.Identity.TrustSource)
	if err != nil {
		return err
	}
	defer func() {
		if !errors.Is(err, peer.ErrDrainTimeout) && !errors.Is(err, proc.ErrDrain) && !errors.Is(err, proc.ErrCleanupTimeout) {
			trust.Close()
		}
	}()
	dir := filepath.Dir(configFile)
	cfg.ListenOn = addr
	run, err := bookingrpc.NewServer(startup, bookingrpc.ServerConfig{
		Server: cfg.Server,
		TLS: peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		Delivery: &bookingrpc.Delivery{Attach: producer.Attach},
		Audience: "booking-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "booking-portal",
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName:                        delegation.ServiceOnly,
					bookingv1.BookingService_CreateReservation_FullMethodName: delegation.RequiresUser,
					bookingv1.BookingService_GetReservation_FullMethodName:    delegation.RequiresUser,
				},
			},
		},
	}, trust, pool)
	if err != nil {
		return err
	}
	cancel()
	return run(ctx)
}
