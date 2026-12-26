package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"example.com/backend/examples/rpc/catalog"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/service"
)

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	file, err := service.ParseConfigFlag("catalog", "examples/rpc/catalog/etc/catalog.yaml", os.Args[1:])
	if err == nil {
		err = run(file)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "catalog", service.LocalStartupReason(err, peer.ErrListen))
		os.Exit(1)
	}
}

func run(file string) error {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := service.Load[service.LocalConfig](file)
	if err != nil {
		return err
	}
	server, err := peer.NewServer(c, func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, catalog.Service{AmountMinor: 12345})
	})
	if err != nil {
		return err
	}
	defer server.Stop()
	return server.Serve(runCtx)
}
