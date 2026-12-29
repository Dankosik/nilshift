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
	common := ServerOptions{
		Name:      opts.Name,
		Postgres:  c.Postgres,
		Open:      postgres.NewPool,
		Preflight: opts.Preflight,
		Telemetry: c.Telemetry,
	}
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

type process struct {
	pool        *pgxpool.Pool
	tel         *telemetry.Handle
	stopMetrics func()
}

func RunServer(ctx context.Context, opts ServerOptions, readinessCheck Check, register Register, build BuildServer) error {
	if opts.Open == nil || readinessCheck == nil || register == nil || build == nil {
		return configerr.ErrAssembly
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var (
		p                process
		resources        *proc.Resources
		server           *peer.Server
		shutdownDeadline time.Time
		err              error
	)
	mount := func(g *grpc.Server) { register(g, p.pool) }
	ready := peer.WithReadiness(func(ctx context.Context) bool {
		return resources.CheckAccess(ctx) == nil && opts.checkReader(ctx, p.pool) == nil && readinessCheck(ctx, p.pool) == nil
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
		if err := p.open(startup, opts); err != nil {
			return err
		}
		if err := opts.checkReader(startup, p.pool); err != nil {
			return err
		}
		if opts.Preflight != nil {
			if err := opts.Preflight(startup, p.pool); err != nil {
				return err
			}
		}
		return readinessCheck(startup, p.pool)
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
	release := p.cleanup(ctx, shutdownDeadline, resources)
	return proc.ServerResult(err, release, peer.ErrServe)
}

func (p *process) open(ctx context.Context, opts ServerOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var startTelemetry func(context.Context) (*telemetry.Handle, error)
	var err error
	if opts.Telemetry != nil && opts.Telemetry.Enabled {
		startTelemetry, err = telemetry.Prepare(opts.Name, *opts.Telemetry)
		if err != nil {
			return err
		}
	}
	p.pool, err = opts.Open(ctx, opts.Name, opts.Postgres)
	if err != nil {
		return err
	}
	if p.pool == nil {
		return configerr.ErrAssembly
	}
	if startTelemetry == nil {
		return nil
	}
	p.tel, err = startTelemetry(ctx)
	if err != nil {
		return err
	}
	p.stopMetrics = postgres.ObservePool(p.pool, poolRole(p.pool))
	return nil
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

func (p *process) cleanup(ctx context.Context, shutdownDeadline time.Time, resources *proc.Resources) error {
	cleanup, done := proc.CleanupContext(ctx, shutdownDeadline, time.Second)
	defer done()
	release := resources.Close(cleanup)
	if !proc.CanReleaseDependencies(release) {
		return release
	}
	end, _ := cleanup.Deadline()
	if p.tel != nil {
		if shutdownErr := p.tel.Shutdown(cleanup, time.Until(end)/2); shutdownErr != nil {
			slog.WarnContext(cleanup, "RPC shutdown", "phase", "telemetry_stopped", "outcome", "failed")
		}
	}
	if p.stopMetrics != nil {
		p.stopMetrics()
	}
	if p.pool != nil && (time.Until(end) <= 0 || postgres.ClosePool(cleanup, p.pool) != nil) {
		slog.ErrorContext(ctx, "RPC shutdown", "phase", "postgres_close_timeout", "acquired", p.pool.Stat().AcquiredConns())
		release = errors.Join(release, proc.ErrCleanupTimeout)
	}
	return release
}
