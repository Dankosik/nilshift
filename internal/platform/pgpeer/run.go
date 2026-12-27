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
	Check    func(context.Context, *pgxpool.Pool) error
	Register func(*grpc.Server, *pgxpool.Pool)
	Prepare  func(context.Context, *proc.Scope) (PreparedDelegation, error)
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

func Run(ctx context.Context, c Config, opts Options, readinessCheck Check, register Register) error {
	return run(ctx, c, opts, nil, readinessCheck, register)
}

func RunDelegated(ctx context.Context, opts DelegatedOptions, readinessCheck Check, register Register) error {
	if opts.Prepare == nil {
		return configerr.ErrAssembly
	}
	c := Config{Postgres: opts.Postgres, RPC: peerapi.Config{Server: opts.Server, TLS: opts.TLS}}
	common := Options{Name: opts.Name, Open: opts.Open, Preflight: opts.Preflight}
	return run(ctx, c, common, opts.Prepare, readinessCheck, register)
}

func run(ctx context.Context, c Config, opts Options, prepare Prepare, readinessCheck Check, register Register) error {
	if opts.Open == nil || readinessCheck == nil || register == nil {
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
		if prepare == nil {
			server, err = peerapi.Service(c.RPC, opts.Methods, mount, ready, drain)
		} else {
			policy, prepareErr := prepare(startup, life)
			if prepareErr != nil {
				return prepareErr
			}
			server, err = peer.NewTLSServer(c.RPC.Server, c.RPC.TLS, policy.AllowedPeers, mount,
				peer.WithUnaryInterceptors(policy.Interceptor), ready, drain)
		}
		if err != nil {
			return err
		}
		pool, err = opts.Open(startup, opts.Name, c.Postgres)
		if err != nil {
			return err
		}
		if pool == nil {
			return configerr.ErrAssembly
		}
		if opts.Preflight != nil {
			if err := opts.Preflight(startup, pool); err != nil {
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
