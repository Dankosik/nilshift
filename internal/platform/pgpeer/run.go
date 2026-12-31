package pgpeer

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

var ErrTrust = service.ErrTrust

type Config struct {
	Telemetry *telemetry.Config `yaml:"Telemetry"`
	Postgres  postgres.Config   `yaml:"Postgres"`
	RPC       peerapi.Config    `yaml:"RPC"`
}

type (
	Check       func(context.Context, *pgxpool.Pool) error
	Mount       func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error)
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
	Telemetry *telemetry.Config
	Postgres  postgres.Config
	Name      string
	Database  Database
	Preflight Check
}

func (o ServerOptions) checkReader(ctx context.Context, pool *pgxpool.Pool) error {
	if o.Database.view == "" {
		return nil
	}
	return postgres.CheckReaderAccess(ctx, pool, o.Database.view)
}

func Run(ctx context.Context, c Config, opts Options, readinessCheck Check, mount Mount) error {
	common := ServerOptions{
		Name:      opts.Name,
		Postgres:  c.Postgres,
		Database:  opts.Database,
		Telemetry: c.Telemetry,
		Preflight: opts.Preflight,
	}
	if writes := opts.Database.writes; writes != nil {
		if err := writes.ValidateTimeout(c.RPC.Server.TimeoutMillis); err != nil {
			return err
		}
	}
	return RunServer(ctx, common, readinessCheck, mount, func(_ *proc.Scope, register func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		return peerapi.Service(c.RPC, opts.Methods, register, serverOpts...)
	})
}

type process struct {
	resources        *proc.Resources
	db               pgrun.Resources
	shutdownDeadline time.Time
}

func RunServer(ctx context.Context, opts ServerOptions, readinessCheck Check, mount Mount, build BuildServer) error {
	if readinessCheck == nil || mount == nil || build == nil {
		return configerr.ErrAssembly
	}
	if writes := opts.Database.writes; writes != nil {
		if err := writes.Validate(); err != nil {
			return err
		}
	} else if strings.TrimSpace(opts.Database.view) == "" {
		return configerr.ErrAssembly
	}
	var p process
	server, err := p.assemble(ctx, opts, readinessCheck, mount, build)
	if err == nil {
		err = server.Serve(ctx)
	}
	if !proc.CanReleaseDependencies(err, peer.ErrDrainTimeout) {
		p.resources.Stop()
		if errors.Is(err, peer.ErrDrainTimeout) {
			p.reportPool(ctx, "drain_timeout")
		} else {
			p.reportPool(ctx, proc.ShutdownCause(err, peer.ErrDrainTimeout).Error())
		}
		return err
	}
	return proc.ServerResult(err, p.cleanup(ctx), peer.ErrServe)
}

func (p *process) assemble(ctx context.Context, opts ServerOptions, readinessCheck Check, mount Mount, build BuildServer) (*peer.Server, error) {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	ready := peer.WithReadiness(func(ctx context.Context) bool {
		return p.resources.CheckAccess(ctx) == nil &&
			opts.checkReader(ctx, p.db.Pool) == nil &&
			readinessCheck(ctx, p.db.Pool) == nil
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
		var register func(*grpc.Server)
		var buildErr error
		server, buildErr = build(life, func(g *grpc.Server) { register(g) }, ready, drain)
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
		register, buildErr = mount(p.db.Pool, life)
		if buildErr != nil {
			return buildErr
		}
		if register == nil {
			return configerr.ErrAssembly
		}
		if err := startup.Err(); err != nil {
			return err
		}
		return readinessCheck(startup, p.db.Pool)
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
	open, role := postgres.NewPool, "app"
	if opts.Database.writes == nil {
		open, role = postgres.NewReaderPool, "reader"
	}
	pool, err := open(ctx, opts.Name, opts.Postgres)
	if err != nil {
		return err
	}
	if err := p.db.Start(ctx, pool, role, startTelemetry); err != nil {
		return err
	}
	if err := opts.checkReader(ctx, p.db.Pool); err != nil {
		return err
	}
	if opts.Preflight != nil {
		return opts.Preflight(ctx, p.db.Pool)
	}
	return nil
}

func (p *process) cleanup(ctx context.Context) error {
	cleanup, done := proc.CleanupContext(ctx, p.shutdownDeadline, time.Second)
	defer done()
	result := p.db.Close(cleanup, p.resources.Close(cleanup))
	if result.TelemetryFailed {
		slog.WarnContext(ctx, "RPC shutdown", "phase", "telemetry_stopped", "outcome", "failed")
	}
	if result.Phase != "" {
		p.reportPool(ctx, result.Phase)
	}
	return result.Err
}

func (p *process) reportPool(ctx context.Context, phase string) {
	slog.ErrorContext(ctx, "RPC shutdown", "phase", phase, "acquired", p.db.Acquired())
}
