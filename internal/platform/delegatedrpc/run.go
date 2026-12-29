package delegatedrpc

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/pgpeer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Telemetry *telemetry.Config    `yaml:"Telemetry"`
	Server    service.Server       `yaml:"Server"`
	TLS       peer.TLS             `yaml:"TLS"`
	Postgres  postgres.Config      `yaml:"Postgres"`
	Trust     identity.TrustSource `yaml:"Trust"`
	Audience  string               `yaml:"Audience"`
}

type Options struct {
	Name      string
	Writes    postgres.WriteBudget
	Peers     map[string]delegation.PeerPolicy
	Scopes    map[string][]string
	Preflight pgpeer.Check
}

func Main(file string, opts Options, readinessCheck pgpeer.Check, register pgpeer.Register) {
	pgpeer.MainConfig(file, opts.Name, func(ctx context.Context, cfg Config) error {
		return Run(ctx, cfg, opts, readinessCheck, register)
	})
}

func Run(ctx context.Context, cfg Config, opts Options, readinessCheck pgpeer.Check, register pgpeer.Register) error {
	if err := opts.Writes.ValidateTimeout(cfg.Server.TimeoutMillis); err != nil {
		return err
	}
	methods, err := opts.requiredMethods()
	if err != nil {
		return err
	}
	build := func(life *proc.Scope, mount func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		guard, err := attachGuard(life, cfg, opts)
		if err != nil {
			return nil, err
		}
		serverOpts = append(serverOpts,
			peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()),
			peer.WithRequiredUnaryMethods(methods...),
		)
		return peer.NewTLSServer(cfg.Server, cfg.TLS, guard.AllowedPeers(), mount, serverOpts...)
	}
	return pgpeer.RunServer(ctx, pgpeer.ServerOptions{
		Name:      opts.Name,
		Postgres:  cfg.Postgres,
		Database:  pgpeer.Application(opts.Writes),
		Preflight: opts.Preflight,
		Telemetry: cfg.Telemetry,
	}, readinessCheck, register, build)
}

func (opts Options) requiredMethods() ([]string, error) {
	var methods []string
	hasProbe := false
	for _, policy := range opts.Peers {
		if slices.Contains(policy.Methods, health.Health_Check_FullMethodName) {
			return nil, identity.ErrConfig.Field("Methods", configerr.Conflict)
		}
		hasProbe = hasProbe || policy.CheckHealth
		methods = append(methods, policy.Methods...)
	}
	if !hasProbe {
		return nil, identity.ErrConfig.Field("Methods", configerr.Required)
	}
	return methods, nil
}

func attachGuard(life *proc.Scope, cfg Config, opts Options) (*delegation.Server, error) {
	trust, err := trustassembly.AttachTrust(life, cfg.Trust)
	if err != nil {
		return nil, err
	}
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{
		Audience: cfg.Audience,
		Peers:    opts.Peers,
		Scopes:   opts.Scopes,
	})
	if err != nil {
		return nil, err
	}
	if err := life.Require(func(ctx context.Context) error {
		err := guard.Ready(ctx)
		if errors.Is(err, identity.ErrUnavailable) {
			return errors.Join(pgpeer.ErrTrust, err)
		}
		return err
	}); err != nil {
		return nil, err
	}
	return guard, nil
}
