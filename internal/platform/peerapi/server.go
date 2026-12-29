package peerapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

	"google.golang.org/grpc"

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

type Methods func(peerDNS string) ([]string, bool)

func Allow(methods ...string) Methods {
	allowed := slices.Clone(methods)
	return func(string) ([]string, bool) { return slices.Clone(allowed), true }
}

func Service(c Config, methods Methods, register func(*grpc.Server), opts ...peer.ServerOption) (*peer.Server, error) {
	if methods == nil {
		return nil, configerr.ErrAssembly
	}
	names, err := rpctls.NormalizePeers(c.AllowedPeers)
	if err != nil {
		return nil, err
	}
	access := make(peer.ServiceAccess, len(names))
	for _, name := range names {
		granted, ok := methods(name)
		if !ok {
			return nil, rpctls.ErrConfig.Field("AllowedPeers", configerr.Invalid)
		}
		access[name] = slices.Clone(granted)
	}
	return peer.NewServiceServer(c.Server, c.TLS, access, register, opts...)
}

func Main(name, file string, methods Methods, register func(*grpc.Server)) {
	run(name, file, func(c Config) (*peer.Server, error) {
		return Service(c, methods, register)
	})
}

func MainLocal(name, file string, register func(*grpc.Server)) {
	run(name, file, func(c service.LocalConfig) (*peer.Server, error) {
		return peer.NewServer(c, register)
	})
}

func run[C any](name, file string, build func(C) (*peer.Server, error)) {
	service.RunConfigured(name, file, func(ctx context.Context, c C) error {
		server, err := build(c)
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
