//go:build integration

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/tests/contract/rpc/catalog"
	"example.com/backend/tests/contract/rpc/gen/catalogv1"
)

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	flags := flag.NewFlagSet("catalog", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	if err := service.ParseFlags(flags, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "catalog", err)
		os.Exit(1)
	}
	if err := run(*file); err != nil {
		reason, ok := configerr.Diagnostic(err)
		if !ok {
			reason = "startup or shutdown failed"
		}
		fmt.Fprintln(os.Stderr, "catalog", reason)
		os.Exit(1)
	}
}

func run(file string) error {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8090", TimeoutMillis: 500, MaxConcurrent: 32, MaxBytes: 4096}
	if file != "" {
		var err error
		c, err = service.Load[service.LocalConfig](file)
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
	return s.Serve(runCtx)
}
