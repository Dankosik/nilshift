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
	"example.com/backend/internal/platform/service/configerr"
)

var ErrTrust = errors.New("trust_unavailable")

type Config struct {
	Postgres postgres.Config `yaml:"Postgres"`
	RPC      peerapi.Config  `yaml:"RPC"`
}

type (
	Check       func(context.Context, *pgxpool.Pool) error
	Register    func(*grpc.Server, *pgxpool.Pool)
	BuildServer func(*proc.Scope, func(*grpc.Server), ...peer.ServerOption) (*peer.Server, error)
)

type Options struct {
	Name      string
	Open      func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	Methods   []string
	Preflight Check
}

type ServerOptions struct {
	Postgres  postgres.Config
	Name      string
	Open      func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	Preflight Check
}

func Run(ctx context.Context, c Config, opts Options, readinessCheck Check, register Register) error {
	common := ServerOptions{Postgres: c.Postgres, Name: opts.Name, Open: opts.Open, Preflight: opts.Preflight}
	return RunServer(ctx, common, readinessCheck, register, func(_ *proc.Scope, mount func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		return peerapi.Service(c.RPC, opts.Methods, mount, serverOpts...)
	})
}

func RunServer(ctx context.Context, opts ServerOptions, readinessCheck Check, register Register, build BuildServer) error {
	if opts.Open == nil || readinessCheck == nil || register == nil || build == nil {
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
		server, err = build(life, mount, ready, drain)
		if err != nil {
			return err
		}
		pool, err = opts.Open(startup, opts.Name, opts.Postgres)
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
	err = proc.CheckStartup(startup, err)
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
