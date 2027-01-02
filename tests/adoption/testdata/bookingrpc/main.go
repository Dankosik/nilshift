package main

import (
	"context"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/booking/jobs/producer"
	bookingrpc "example.com/backend/tests/integration/booking/rpc"
	"example.com/backend/tests/integration/booking/rpc/gen/bookingv1"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, os.Args[1], os.Args[2]); err != nil {
		panic(err)
	}
}

func serve(ctx context.Context, configFile, addr string) error {
	cfg, err := service.Load[bearerapi.Config](configFile)
	if err != nil {
		return err
	}
	dir := filepath.Dir(configFile)
	cfg.ListenOn = addr
	owner := bookingrpc.ServerConfig{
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
				ClientID:    "booking-portal",
				CheckHealth: true,
				Methods: []string{
					bookingv1.BookingService_CreateReservation_FullMethodName,
					bookingv1.BookingService_GetReservation_FullMethodName,
				},
			},
		},
	}
	return owner.Run(ctx, cfg.Postgres, cfg.Identity.TrustSource)
}
