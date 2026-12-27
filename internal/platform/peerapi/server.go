package peerapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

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

func MainLocal(name, file string, register func(*grpc.Server)) {
	service.RunConfigured(name, file, func(ctx context.Context, c service.LocalConfig) error {
		server, err := peer.NewServer(c, register)
		if err != nil {
			return err
		}
		return server.Serve(ctx)
	}, func(err error) {
		fmt.Fprintln(os.Stderr, name, failure(err))
	})
}

func failure(err error) string {
	for _, cause := range []error{peer.ErrDrainTimeout, peer.ErrServe} {
		if errors.Is(err, cause) {
			return cause.Error()
		}
	}
	return service.LocalStartupReason(err, peer.ErrListen)
}
