package peerapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

type Config struct {
	Server       service.Server `yaml:"Server"`
	TLS          peer.TLS       `yaml:"TLS"`
	AllowedPeers []string       `yaml:"AllowedPeers"`
}

func Service(c Config, methods []string, register func(*grpc.Server), opts ...peer.ServerOption) (*peer.Server, error) {
	if !slices.Contains(methods, health.Health_Check_FullMethodName) {
		return nil, rpctls.ErrConfig.Field("AllowedMethods", configerr.Required)
	}
	guard, err := peer.ServiceOnlyInterceptor(c.AllowedPeers, methods)
	if err != nil {
		return nil, err
	}
	withGuard := append([]peer.ServerOption{peer.WithUnaryInterceptors(guard)}, opts...)
	return peer.NewTLSServer(c.Server, c.TLS, c.AllowedPeers, register, withGuard...)
}

func Local(name, file string, register func(*grpc.Server)) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	path, err := service.ParseConfigFlag(name, file, os.Args[1:])
	if err == nil {
		err = run(ctx, path, register)
	}
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, name, failure(err))
		os.Exit(1)
	}
}

func failure(err error) string {
	for _, cause := range []error{peer.ErrDrainTimeout, peer.ErrServe} {
		if errors.Is(err, cause) {
			return cause.Error()
		}
	}
	return service.LocalStartupReason(err, peer.ErrListen)
}

func run(ctx context.Context, file string, register func(*grpc.Server)) error {
	c, err := service.Load[service.LocalConfig](file)
	if err != nil {
		return err
	}
	server, err := peer.NewServer(c, register)
	if err != nil {
		return err
	}
	return server.Serve(ctx)
}
