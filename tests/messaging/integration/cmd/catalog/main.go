//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/contract/rpc/catalog"
	"example.com/backend/tests/contract/rpc/gen/catalogv1"
)

func main() {
	service.Main(command)
}

func command(ctx context.Context, args []string, stderr io.Writer) int {
	if err := run(ctx, args); err != nil {
		reason := service.LocalStartupReason(err)
		switch {
		case errors.Is(err, peer.ErrDrainTimeout):
			reason = peer.ErrDrainTimeout.Error()
		case errors.Is(err, peer.ErrServe):
			reason = peer.ErrServe.Error()
		}
		_, _ = fmt.Fprintln(stderr, "catalog", reason)
		return 1
	}
	return 0
}

func run(ctx context.Context, args []string) error {
	c := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8090", TimeoutMillis: 500, MaxConcurrent: 32, MaxBytes: 4096}
	if len(args) != 0 {
		var err error
		c, err = service.LoadConfig[service.LocalConfig](ctx, "", args)
		if err != nil {
			return err
		}
	}
	if addr := os.Getenv("CATALOG_ADDR"); addr != "" {
		c.ListenOn = addr
	}
	server := catalog.Service{AmountMinor: 100}
	s, err := peer.NewServer(c, func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, server)
	})
	if err != nil {
		return err
	}
	return s.Serve(ctx)
}
