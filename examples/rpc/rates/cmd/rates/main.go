package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/rates"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/service"
)

func main() {
	slog.SetDefault(service.NewLogger(os.Stdout))
	file, err := service.ParseConfigFlag("rates", "examples/rpc/rates/etc/rates.yaml", os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "rates failed to start or close, check configuration and local ports")
		os.Exit(1)
	}
	if err := run(file); err != nil {
		if errors.Is(err, peer.ErrListen) {
			fmt.Fprintln(os.Stderr, "rates listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "rates failed to start or close, check configuration and local ports")
		}
		os.Exit(1)
	}
}

func run(file string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := service.Load[service.LocalConfig](file)
	if err != nil {
		return err
	}

	s, err := peer.NewServer(c, func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, rates.Service{})
	})
	if err != nil {
		return err
	}
	defer s.Stop()
	return s.Serve(ctx)
}
