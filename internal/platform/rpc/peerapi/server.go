// Package peerapi provides configuration and process entry points for
// standalone unary gRPC peer servers without database ownership.
package peerapi

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

// Config configures a mutual TLS unary gRPC peer service.
type Config struct {
	// Server configures listener, timeout, payload, concurrency, and drain bounds.
	Server service.Server `yaml:"Server"`
	// TLS supplies the explicit CA bundle and server certificate/key paths.
	TLS peer.TLS `yaml:"TLS"`
	// AllowedPeers lists exact lowercase DNS SAN identities permitted to connect.
	AllowedPeers []string `yaml:"AllowedPeers"`
}

// Methods resolves the unary gRPC full method names a peer DNS identity may
// invoke. Returning false rejects that peer during service startup.
type Methods func(peerDNS string) ([]string, bool)

// Allow returns a [Methods] policy granting every configured peer the same
// list of unary gRPC full method names.
func Allow(methods ...string) Methods {
	allowed := slices.Clone(methods)
	return func(string) ([]string, bool) { return slices.Clone(allowed), true }
}

// Service validates c.AllowedPeers, expands each peer's method grants via
// methods, and constructs a mutual TLS [*peer.Server].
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

// Main loads YAML [Config] from file (or CLI flags), builds a mutual TLS
// server with [Service], and serves until termination.
func Main(name, file string, methods Methods, register func(*grpc.Server)) {
	run(name, file, func(c Config) (*peer.Server, error) {
		return Service(c, methods, register)
	})
}

// MainLocal loads YAML [service.LocalConfig] from file (or CLI flags), builds
// a plaintext loopback server with [peer.NewServer], and serves until
// termination.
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
	}, failure)
}

func failure(err error) string {
	for _, cause := range []error{peer.ErrDrainTimeout, peer.ErrServe} {
		if errors.Is(err, cause) {
			return cause.Error()
		}
	}
	return service.LocalStartupReason(err)
}
