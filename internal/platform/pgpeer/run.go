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
		Telemetry: c.Telemetry,
		Preflight: opts.Preflight,
	}
	db := opts.Database
	switch {
	case strings.TrimSpace(db.view) != "":
		common.Open = postgres.NewReaderPool
		common.readerView = db.view
	case db.writes != nil:
		if err := db.writes.ValidateTimeout(c.RPC.Server.TimeoutMillis); err != nil {
			return err
		}
		common.Open = postgres.NewPool
	default:
		return configerr.ErrAssembly
	}
	return RunServer(ctx, common, readinessCheck, register, func(_ *proc.Scope, mount func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		return peerapi.Service(c.RPC, opts.Methods, mount, serverOpts...)
	})
}

type process struct {
	resources        *proc.Resources
	pool             *pgxpool.Pool
	tel              *telemetry.Handle
	stopMetrics      func()
	shutdownDeadline time.Time
}

func RunServer(ctx context.Context, opts ServerOptions, readinessCheck Check, register Register, build BuildServer) error {
	if opts.Open == nil || readinessCheck == nil || register == nil || build == nil {
		return configerr.ErrAssembly
	}
	var p process
	server, err := p.assemble(ctx, opts, readinessCheck, register, build)
	if err == nil {
		err = server.Serve(ctx)
		if errors.Is(err, peer.ErrDrainTimeout) {
			return err
		}
	}
	return proc.ServerResult(err, p.cleanup(ctx), peer.ErrServe)
}

func (p *process) assemble(ctx context.Context, opts ServerOptions, readinessCheck Check, register Register, build BuildServer) (*peer.Server, error) {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	mount := func(g *grpc.Server) { register(g, p.pool) }
	ready := peer.WithReadiness(func(ctx context.Context) bool {
		return p.resources.CheckAccess(ctx) == nil &&
			opts.checkReader(ctx, p.pool) == nil &&
			readinessCheck(ctx, p.pool) == nil
	})
	drain := peer.WithDrainSignal(func(end time.Time) {
		p.shutdownDeadline = end
		p.resources.Stop()
	})

	var server *peer.Server
	var err error
	p.resources, err = proc.Assemble(func(life *proc.Scope) error {
		if err := startup.Err(); err != nil {
			return err
		}
		var buildErr error
		server, buildErr = build(life, mount, ready, drain)
		if buildErr != nil {
			return buildErr
		}
		if server == nil {
			return configerr.ErrAssembly
		}
		if err := p.open(startup, opts); err != nil {
			return err
		}
		if err := startup.Err(); err != nil {
			return err
		}
		return readinessCheck(startup, p.pool)
	})
	if err == nil {
		err = p.resources.CheckStartupAccess(startup)
	}
	return server, proc.CheckStartup(startup, err)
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
	if startTelemetry != nil {
		p.tel, err = startTelemetry(ctx)
		if err != nil {
			return err
		}
		p.stopMetrics = postgres.ObservePool(p.pool, poolRole(p.pool))
	}
	if err := opts.checkReader(ctx, p.pool); err != nil {
		return err
	}
	if opts.Preflight != nil {
		return opts.Preflight(ctx, p.pool)
	}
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

func (p *process) cleanup(ctx context.Context) error {
	cleanup, done := proc.CleanupContext(ctx, p.shutdownDeadline, time.Second)
	defer done()
	release := p.resources.Close(cleanup)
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
