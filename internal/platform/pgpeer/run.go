package pgpeer

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

var ErrTrust = errors.New("trust_unavailable")

type Config struct {
	Postgres postgres.Config `yaml:"Postgres"`
	RPC      peerapi.Config  `yaml:"RPC"`
}

type (
	Check         func(context.Context, *pgxpool.Pool) error
	Register      func(*grpc.Server, *pgxpool.Pool)
	Prepare       func(context.Context, *proc.Scope) (PreparedDelegation, error)
	serverBuilder func(context.Context, *proc.Scope, func(*grpc.Server), ...peer.ServerOption) (*peer.Server, error)
)

type PreparedDelegation struct {
	Interceptor  grpc.UnaryServerInterceptor
	AllowedPeers []string
}

type Options struct {
	Name      string
	Open      func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	Methods   []string
	Preflight Check
}

type DelegatedOptions struct {
	Server   service.Server
	TLS      peer.TLS
	Postgres postgres.Config

	Name      string
	Open      func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	Preflight Check
	Prepare   Prepare
}

type runOptions struct {
	postgres  postgres.Config
	name      string
	open      func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	preflight Check
}

func Run(ctx context.Context, c Config, opts Options, readinessCheck Check, register Register) error {
	common := runOptions{postgres: c.Postgres, name: opts.Name, open: opts.Open, preflight: opts.Preflight}
	return run(ctx, common, readinessCheck, register, func(_ context.Context, _ *proc.Scope, mount func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		return peerapi.Service(c.RPC, opts.Methods, mount, serverOpts...)
	})
}

func RunDelegated(ctx context.Context, opts DelegatedOptions, readinessCheck Check, register Register) error {
	if opts.Prepare == nil {
		return configerr.ErrAssembly
	}
	common := runOptions{postgres: opts.Postgres, name: opts.Name, open: opts.Open, preflight: opts.Preflight}
	return run(ctx, common, readinessCheck, register, func(ctx context.Context, life *proc.Scope, mount func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		policy, err := opts.Prepare(ctx, life)
		if err != nil {
			return nil, err
		}
		withGuard := append([]peer.ServerOption{peer.WithUnaryInterceptors(policy.Interceptor)}, serverOpts...)
		return peer.NewTLSServer(opts.Server, opts.TLS, policy.AllowedPeers, mount, withGuard...)
	})
}

func run(ctx context.Context, opts runOptions, readinessCheck Check, register Register, build serverBuilder) error {
	if opts.open == nil || readinessCheck == nil || register == nil {
		return configerr.ErrAssembly
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var (
		pool             *pgxpool.Pool
		resources        *proc.Resources
		server           *peer.Server
		shutdownDeadline time.Time
		err              error
	)
	mount := func(g *grpc.Server) { register(g, pool) }
	ready := peer.WithReadiness(func(ctx context.Context) bool {
		return resources.CheckAccess(ctx) == nil && readinessCheck(ctx, pool) == nil
	})
	drain := peer.WithDrainSignal(func(end time.Time) {
		shutdownDeadline = end
		resources.Stop()
	})
	resources, err = proc.Assemble(func(life *proc.Scope) error {
		if err := startup.Err(); err != nil {
			return err
		}
		var err error
		server, err = build(startup, life, mount, ready, drain)
		if err != nil {
			return err
		}
		pool, err = opts.open(startup, opts.name, opts.postgres)
		if err != nil {
			return err
		}
		if pool == nil {
			return configerr.ErrAssembly
		}
		if opts.preflight != nil {
			if err := opts.preflight(startup, pool); err != nil {
				return err
			}
		}
		return readinessCheck(startup, pool)
	})
	if err == nil {
		err = resources.CheckAccess(startup)
	}
	cancel()
	if err == nil {
		err = server.Serve(ctx)
		if errors.Is(err, peer.ErrDrainTimeout) {
			return err
		}
	}
	release := cleanup(ctx, shutdownDeadline, resources, pool)
	return proc.ServerResult(err, release, peer.ErrServe)
}

func cleanup(ctx context.Context, shutdownDeadline time.Time, resources *proc.Resources, pool *pgxpool.Pool) error {
	cleanup, done := proc.CleanupContext(ctx, shutdownDeadline, time.Second)
	defer done()
	release := resources.Close(cleanup)
	if pool != nil && proc.CanReleaseDependencies(release) {
		end, _ := cleanup.Deadline()
		if time.Until(end) <= 0 || postgres.ClosePool(cleanup, pool) != nil {
			slog.ErrorContext(ctx, "RPC shutdown", "phase", "postgres_close_timeout", "acquired", pool.Stat().AcquiredConns())
			release = errors.Join(release, proc.ErrCleanupTimeout)
		}
	}
	return release
}
