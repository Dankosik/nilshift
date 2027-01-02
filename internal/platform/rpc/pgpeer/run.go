// Package pgpeer runs a PostgreSQL-backed unary gRPC peer server with startup
// preflight checks, readiness probing, graceful drain, and ordered resource
// cleanup.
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
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

// ErrTrust indicates that a required identity trust source was unavailable
// during startup preflight.
var ErrTrust = service.ErrTrust

const poolCloseTimeout = time.Second

// Config configures a PostgreSQL-backed mutual TLS peer gRPC service.
type Config struct {
	Telemetry *telemetry.Config `yaml:"Telemetry"`
	Postgres  postgres.Config   `yaml:"Postgres"`
	RPC       peerapi.Config    `yaml:"RPC"`
}

type (
	// Check verifies database access or schema invariants against pool during
	// startup preflight or readiness probes.
	Check func(context.Context, *pgxpool.Pool) error
	// Mount constructs RPC handlers using pool and life and returns the gRPC
	// service registration callback.
	Mount func(*pgxpool.Pool, *proc.Scope) (func(*grpc.Server), error)
	// BuildServer builds a [*peer.Server] using the runner's registration,
	// readiness, and drain options.
	BuildServer func(*proc.Scope, func(*grpc.Server), ...peer.ServerOption) (*peer.Server, error)
)

// Options configures a standard mutual TLS PostgreSQL peer service for [Run]
// and [Main].
type Options struct {
	Name string
	// ConfigFile optionally sets the default YAML config path for [Main]
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	Database   Database
	Methods    peerapi.Methods
	Preflight  Check
}

// Database selects the PostgreSQL role opened by [Run] or [RunServer].
// Construct with [Reader] or [Application]; the zero value fails assembly.
type Database struct {
	view   string
	writes *postgres.WriteBudget
}

// Reader opens a read-only PostgreSQL pool and checks reader access to view on
// startup and every readiness probe.
func Reader(view string) Database {
	return Database{view: view}
}

// Application opens an application read/write PostgreSQL pool bounded by writes.
func Application(writes postgres.WriteBudget) Database {
	return Database{writes: &writes}
}

// ServerOptions configures [RunServer] when supplying a custom [BuildServer]
// such as a delegated authentication server.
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

// Run validates application write budgets against c.RPC.Server.TimeoutMillis
// and runs a mutual TLS peer server built via [peerapi.Service].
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

// RunServer assembles telemetry, PostgreSQL, mounted services, and the peer
// server under a 5-second startup budget, serves until ctx is canceled, and
// closes resources in reverse order. When drain times out with active handlers
// ([peer.ErrDrainTimeout]), dependencies are kept open until exit rather than
// closed out from under running RPCs.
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
	cleanup, done := proc.CleanupContext(ctx, p.shutdownDeadline, poolCloseTimeout+p.db.FlushReserve())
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
