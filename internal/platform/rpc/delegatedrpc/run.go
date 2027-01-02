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
	// Telemetry optionally configures OTLP trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
	// Server configures listener, timeout, message-size, concurrency, and drain bounds.
	Server service.Server `yaml:"Server"`
	// TLS supplies the server's mutual TLS CA bundle and certificate/key paths.
	TLS peer.TLS `yaml:"TLS"`
	// Postgres configures the application database pool and timeouts.
	Postgres postgres.Config `yaml:"Postgres"`
	// Trust configures the OIDC issuer and CA roots verifying delegated user tokens.
	Trust identity.TrustSource `yaml:"Trust"`
	// Audience is the required aud claim on incoming delegated access tokens.
	Audience string `yaml:"Audience"`
}

// Options configures service policy and database write budgets for [Run] and
// [Main]. At least one peer in Peers must enable CheckHealth, and
// grpc.health.v1.Health/Check must not be listed in PeerPolicy.Methods.
type Options struct {
	// Name identifies the service in diagnostics, telemetry, and pool metadata.
	Name string
	// ConfigFile optionally sets the default YAML config path for [Main]
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	// Writes bounds the PostgreSQL write budget validated against Server.TimeoutMillis.
	Writes postgres.WriteBudget
	// Peers maps exact mTLS peer DNS identities to their delegated workload policies.
	Peers map[string]delegation.PeerPolicy
	// Scopes maps each unary gRPC full method name to its required delegated user scopes.
	Scopes map[string][]string
	// Preflight optionally runs schema or startup checks against PostgreSQL before serving.
	Preflight pgpeer.Check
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
	srv := &ownerServer{cfg: cfg, opts: opts}
	return pgpeer.RunServer(ctx, pgpeer.ServerOptions{
		Name:      opts.Name,
		Postgres:  cfg.Postgres,
		Database:  pgpeer.Application(opts.Writes),
		Preflight: srv.preflight,
		Telemetry: cfg.Telemetry,
	}, readinessCheck, mount, srv.build)
}

type ownerServer struct {
	cfg   Config
	opts  Options
	guard *delegation.Server
}

func (s *ownerServer) build(life *proc.Scope, register func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
	trust, err := trustassembly.AttachTrust(life, s.cfg.Trust)
	if err != nil {
		return nil, err
	}
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{
		Audience: s.cfg.Audience,
		Peers:    s.opts.Peers,
		Scopes:   s.opts.Scopes,
	})
	if err != nil {
		return nil, err
	}
	s.guard = guard
	return guard.NewTLSServer(s.cfg.Server, s.cfg.TLS, register, serverOpts...)
}

func (s *ownerServer) preflight(ctx context.Context, pool *pgxpool.Pool) error {
	if s.opts.Preflight != nil {
		if err := s.opts.Preflight(ctx, pool); err != nil {
			return err
		}
	}
	err := s.guard.Ready(ctx)
	if errors.Is(err, identity.ErrUnavailable) {
		return errors.Join(pgpeer.ErrTrust, err)
	}
	return err
}

func (opts Options) validateProbes() error {
	if len(opts.Peers) == 0 {
		return identity.ErrConfig.Field("Peers", configerr.Required)
	}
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
