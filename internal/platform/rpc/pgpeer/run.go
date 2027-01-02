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

const (
	startupTimeout   = 5 * time.Second
	poolCloseTimeout = time.Second
)

// Config configures a PostgreSQL-backed mutual TLS peer gRPC service.
type Config struct {
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
	// Postgres configures the PostgreSQL connection pool.
	Postgres postgres.Config `yaml:"Postgres"`
	// RPC configures the mutual TLS unary gRPC server and allowed peers.
	RPC peerapi.Config `yaml:"RPC"`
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
	// Name identifies the service in logs, telemetry, and pool diagnostics.
	Name string
	// ConfigFile optionally sets the default YAML config path for [Main]
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	// Database selects the PostgreSQL role and write budget or reader view.
	Database Database
	// Methods resolves allowed unary gRPC full method names per peer DNS identity.
	Methods peerapi.Methods
	// Preflight optionally verifies schema invariants once during startup.
	Preflight Check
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

func (d Database) validate() error {
	if d.writes != nil {
		return d.writes.Validate()
	}
	if strings.TrimSpace(d.view) == "" {
		return configerr.ErrAssembly
	}
	return nil
}

func (d Database) validateTimeout(timeoutMillis int64) error {
	if d.writes == nil {
		return nil
	}
	return d.writes.ValidateTimeout(timeoutMillis)
}

func (d Database) openPool(ctx context.Context, name string, cfg postgres.Config) (*pgxpool.Pool, string, error) {
	if d.writes == nil {
		pool, err := postgres.NewReaderPool(ctx, name, cfg)
		return pool, "reader", err
	}
	pool, err := postgres.NewPool(ctx, name, cfg)
	return pool, "app", err
}

func (d Database) checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if d.view == "" {
		return nil
	}
	return postgres.CheckReaderAccess(ctx, pool, d.view)
}

// ServerOptions configures [RunServer] when supplying a custom [BuildServer]
// such as a delegated authentication server.
type ServerOptions struct {
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config
	// Postgres configures the PostgreSQL connection pool.
	Postgres postgres.Config
	// Name identifies the service in logs, telemetry, and pool diagnostics.
	Name string
	// Database selects the PostgreSQL role and write budget or reader view.
	Database Database
	// Preflight optionally verifies schema invariants once during startup.
	Preflight Check
}

// Run validates application write budgets against c.RPC.Server.TimeoutMillis
// and runs a mutual TLS peer server built via [peerapi.Service].
func Run(ctx context.Context, c Config, opts Options, readinessCheck Check, mount Mount) error {
	if err := opts.Database.validateTimeout(c.RPC.Server.TimeoutMillis); err != nil {
		return err
	}
	common := ServerOptions{
		Name:      opts.Name,
		Postgres:  c.Postgres,
		Database:  opts.Database,
		Telemetry: c.Telemetry,
		Preflight: opts.Preflight,
	}
	build := func(_ *proc.Scope, register func(*grpc.Server), serverOpts ...peer.ServerOption) (*peer.Server, error) {
		return peerapi.Service(c.RPC, opts.Methods, register, serverOpts...)
	}
	return RunServer(ctx, common, readinessCheck, mount, build)
}

type process struct {
	opts           ServerOptions
	readinessCheck Check
	mount          Mount
	build          BuildServer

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
	if err := opts.Database.validate(); err != nil {
		return err
	}
	p := process{
		opts:           opts,
		readinessCheck: readinessCheck,
		mount:          mount,
		build:          build,
	}
	server, err := p.assemble(ctx)
	if err == nil {
		err = server.Serve(ctx)
	}
	if !proc.CanReleaseDependencies(err, peer.ErrDrainTimeout) {
		p.resources.Stop()
		p.reportPool(ctx, unreleasablePhase(err))
		return err
	}
	return proc.ServerResult(err, p.cleanup(ctx), peer.ErrServe)
}

func unreleasablePhase(err error) string {
	if errors.Is(err, peer.ErrDrainTimeout) {
		return "drain_timeout"
	}
	return proc.ShutdownCause(err, peer.ErrDrainTimeout).Error()
}

func (p *process) readiness(ctx context.Context) bool {
	return p.resources.CheckAccess(ctx) == nil &&
		p.opts.Database.checkAccess(ctx, p.db.Pool) == nil &&
		p.readinessCheck(ctx, p.db.Pool) == nil
}

func (p *process) beginDrain(end time.Time) {
	p.shutdownDeadline = end
	p.resources.Stop()
}

func (p *process) assemble(ctx context.Context) (*peer.Server, error) {
	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	var server *peer.Server
	var err error
	p.resources, err = proc.Assemble(func(life *proc.Scope) error {
		var buildErr error
		server, buildErr = p.assembleScope(startup, life)
		return buildErr
	})
	if err == nil {
		err = p.resources.CheckStartupAccess(startup)
	}
	return server, proc.CheckStartup(startup, err)
}

func (p *process) assembleScope(startup context.Context, life *proc.Scope) (*peer.Server, error) {
	if err := startup.Err(); err != nil {
		return nil, err
	}
	var register func(*grpc.Server)
	server, err := p.build(
		life,
		func(g *grpc.Server) { register(g) },
		peer.WithReadiness(p.readiness),
		peer.WithDrainSignal(p.beginDrain),
	)
	if err != nil {
		return nil, err
	}
	if server == nil {
		return nil, configerr.ErrAssembly
	}
	if err := p.open(startup); err != nil {
		return nil, err
	}
	if err := startup.Err(); err != nil {
		return nil, err
	}
	register, err = p.mount(p.db.Pool, life)
	if err != nil {
		return nil, err
	}
	if register == nil {
		return nil, configerr.ErrAssembly
	}
	if err := startup.Err(); err != nil {
		return nil, err
	}
	if err := p.readinessCheck(startup, p.db.Pool); err != nil {
		return nil, err
	}
	return server, nil
}

func (p *process) open(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var startTelemetry func(context.Context) (*telemetry.Handle, error)
	if cfg := p.opts.Telemetry; cfg != nil && cfg.Enabled {
		var err error
		startTelemetry, err = telemetry.Prepare(p.opts.Name, *cfg)
		if err != nil {
			return err
		}
	}
	pool, role, err := p.opts.Database.openPool(ctx, p.opts.Name, p.opts.Postgres)
	if err != nil {
		return err
	}
	if err := p.db.Start(ctx, pool, role, startTelemetry); err != nil {
		return err
	}
	if err := p.opts.Database.checkAccess(ctx, p.db.Pool); err != nil {
		return err
	}
	if p.opts.Preflight != nil {
		return p.opts.Preflight(ctx, p.db.Pool)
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
