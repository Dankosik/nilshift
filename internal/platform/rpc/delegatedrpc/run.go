// Package delegatedrpc runs a PostgreSQL-backed unary gRPC service protected by
// mutual TLS workload identity and RFC 8693 delegated user token verification.
package delegatedrpc

import (
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

// Config configures a PostgreSQL-backed delegated unary gRPC service.
type Config struct {
	Telemetry *telemetry.Config    `yaml:"Telemetry"`
	Server    service.Server       `yaml:"Server"`
	TLS       peer.TLS             `yaml:"TLS"`
	Postgres  postgres.Config      `yaml:"Postgres"`
	Trust     identity.TrustSource `yaml:"Trust"`
	Audience  string               `yaml:"Audience"`
}

// Options configures service policy and database write budgets for [Run] and
// [Main]. At least one peer in Peers must enable CheckHealth, and
// grpc.health.v1.Health/Check must not be listed in PeerPolicy.Methods.
type Options struct {
	Name string
	// ConfigFile optionally sets the default YAML config path for [Main]
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	Writes     postgres.WriteBudget
	Peers      map[string]delegation.PeerPolicy
	Scopes     map[string][]string
	Preflight  pgpeer.Check
}

// Main loads YAML [Config] using opts.ConfigFile (overridable via -f; required
// when empty) and executes [Run] through [pgpeer.MainConfig].
func Main(opts Options, readinessCheck pgpeer.Check, mount pgpeer.Mount) {
	pgpeer.MainConfig(opts.ConfigFile, opts.Name, func(ctx context.Context, cfg Config) error {
		return Run(ctx, cfg, opts, readinessCheck, mount)
	})
}

// Run validates write budgets and health-probe policy, attaches the identity
// trust source and [delegation.Server], verifies trust readiness during
// startup preflight (mapping unavailability to [pgpeer.ErrTrust]), and runs
// the application database peer server via [pgpeer.RunServer].
func Run(ctx context.Context, cfg Config, opts Options, readinessCheck pgpeer.Check, mount pgpeer.Mount) error {
	if err := opts.Writes.ValidateTimeout(cfg.Server.TimeoutMillis); err != nil {
		return err
	}
	if err := opts.validateProbes(); err != nil {
		return err
	}
	var guard *delegation.Server
	build := func(life *proc.Scope, register func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		trust, err := trustassembly.AttachTrust(life, cfg.Trust)
		if err != nil {
			return nil, err
		}
		guard, err = delegation.NewServer(trust, delegation.ServerConfig{
			Audience: cfg.Audience,
			Peers:    opts.Peers,
			Scopes:   opts.Scopes,
		})
		if err != nil {
			return nil, err
		}
		return guard.NewTLSServer(cfg.Server, cfg.TLS, register, serverOpts...)
	}
	preflight := func(ctx context.Context, pool *pgxpool.Pool) error {
		if opts.Preflight != nil {
			if err := opts.Preflight(ctx, pool); err != nil {
				return err
			}
		}
		err := guard.Ready(ctx)
		if errors.Is(err, identity.ErrUnavailable) {
			return errors.Join(pgpeer.ErrTrust, err)
		}
		return err
	}
	return pgpeer.RunServer(ctx, pgpeer.ServerOptions{
		Name:      opts.Name,
		Postgres:  cfg.Postgres,
		Database:  pgpeer.Application(opts.Writes),
		Preflight: preflight,
		Telemetry: cfg.Telemetry,
	}, readinessCheck, mount, build)
}

func (opts Options) validateProbes() error {
	hasProbe := false
	for _, policy := range opts.Peers {
		if slices.Contains(policy.Methods, health.Health_Check_FullMethodName) {
			return identity.ErrConfig.Field("Methods", configerr.Conflict)
		}
		hasProbe = hasProbe || policy.CheckHealth
	}
	if !hasProbe {
		return identity.ErrConfig.Field("Methods", configerr.Required)
	}
	return nil
}
