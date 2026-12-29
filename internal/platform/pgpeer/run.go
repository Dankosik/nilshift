package pgpeer

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

var ErrTrust = errors.New("trust_unavailable")

type Config struct {
	Telemetry *telemetry.Config `yaml:"Telemetry"`
	Postgres  postgres.Config   `yaml:"Postgres"`
	RPC       peerapi.Config    `yaml:"RPC"`
}

type (
	Check       func(context.Context, *pgxpool.Pool) error
	Register    func(*grpc.Server, *pgxpool.Pool)
	BuildServer func(*proc.Scope, func(*grpc.Server), ...peer.ServerOption) (*peer.Server, error)
)

type Options struct {
	Name      string
	Database  Database
	Methods   peerapi.Methods
	Preflight Check
}

type Database struct {
	view   string
	writes *postgres.WriteBudget
}

func Reader(view string) Database {
	return Database{view: view}
}

func Application(writes postgres.WriteBudget) Database {
	return Database{writes: &writes}
}

type ServerOptions struct {
	Telemetry  *telemetry.Config
	Postgres   postgres.Config
	Name       string
	Open       func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	Preflight  Check
	readerView string
}

func (o ServerOptions) checkReader(ctx context.Context, pool *pgxpool.Pool) error {
	if o.readerView == "" {
		return nil
	}
	return postgres.CheckReaderAccess(ctx, pool, o.readerView)
}

func Run(ctx context.Context, c Config, opts Options, readinessCheck Check, register Register) error {
	common := ServerOptions{Postgres: c.Postgres, Name: opts.Name, Open: postgres.NewPool, Preflight: opts.Preflight, Telemetry: c.Telemetry}
	if view := opts.Database.view; strings.TrimSpace(view) != "" {
		common.Open = postgres.NewReaderPool
		common.readerView = view
	} else if opts.Database.writes == nil {
		return configerr.ErrAssembly
	} else if err := opts.Database.writes.ValidateTimeout(c.RPC.Server.TimeoutMillis); err != nil {
		return err
	}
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
		tel              *telemetry.Handle
		stopMetrics      func()
		resources        *proc.Resources
		server           *peer.Server
		shutdownDeadline time.Time
		err              error
	)
	mount := func(g *grpc.Server) { register(g, pool) }
	ready := peer.WithReadiness(func(ctx context.Context) bool {
		return resources.CheckAccess(ctx) == nil && opts.checkReader(ctx, pool) == nil && readinessCheck(ctx, pool) == nil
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
		var startTelemetry func(context.Context) (*telemetry.Handle, error)
		if opts.Telemetry != nil && opts.Telemetry.Enabled {
			startTelemetry, err = telemetry.Prepare(opts.Name, *opts.Telemetry)
			if err != nil {
				return err
			}
		}
		pool, err = opts.Open(startup, opts.Name, opts.Postgres)
		if err != nil {
			return err
		}
		if pool == nil {
			return configerr.ErrAssembly
		}
		if startTelemetry != nil {
			tel, err = startTelemetry(startup)
			if err != nil {
				return err
			}
			stopMetrics = postgres.ObservePool(pool, poolRole(pool))
		}
		if err := opts.checkReader(startup, pool); err != nil {
			return err
		}
		if opts.Preflight != nil {
			if err := opts.Preflight(startup, pool); err != nil {
				return err
			}
		}
		return readinessCheck(startup, pool)
	})
	if err == nil {
		err = resources.CheckStartupAccess(startup)
	}
	err = proc.CheckStartup(startup, err)
	cancel()
	if err == nil {
		err = server.Serve(ctx)
		if errors.Is(err, peer.ErrDrainTimeout) {
			return err
		}
	}
	release := cleanup(ctx, shutdownDeadline, resources, pool, tel, stopMetrics)
	return proc.ServerResult(err, release, peer.ErrServe)
}

func poolRole(pool *pgxpool.Pool) string {
	cfg := pool.Config().ConnConfig
	switch cfg.User {
	case cfg.Database + "_app":
		return "app"
	case cfg.Database + "_reader":
		return "reader"
	case cfg.Database + "_worker":
		return "worker"
	default:
		return "other"
	}
}

func cleanup(ctx context.Context, shutdownDeadline time.Time, resources *proc.Resources, pool *pgxpool.Pool, tel *telemetry.Handle, stopMetrics func()) error {
	cleanup, done := proc.CleanupContext(ctx, shutdownDeadline, time.Second)
	defer done()
	release := resources.Close(cleanup)
	if !proc.CanReleaseDependencies(release) {
		return release
	}
	end, _ := cleanup.Deadline()
	if tel != nil {
		if shutdownErr := tel.Shutdown(cleanup, time.Until(end)/2); shutdownErr != nil {
			slog.WarnContext(cleanup, "RPC shutdown", "phase", "telemetry_stopped", "outcome", "failed")
		}
		if stopMetrics != nil {
			stopMetrics()
		}
	}
	if pool != nil && (time.Until(end) <= 0 || postgres.ClosePool(cleanup, pool) != nil) {
		slog.ErrorContext(ctx, "RPC shutdown", "phase", "postgres_close_timeout", "acquired", pool.Stat().AcquiredConns())
		release = errors.Join(release, proc.ErrCleanupTimeout)
	}
	return release
}
