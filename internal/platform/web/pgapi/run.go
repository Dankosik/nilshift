// Package pgapi provides Layer 2 process runners for HTTP and TLS 1.3 HTTPS
// services backed by a PostgreSQL connection pool and optional OpenTelemetry
// export.
//
// Startup validates pre-pool dependencies before dialing PostgreSQL, opens a
// role-scoped pool (App, Webhook, or Reader), runs startup schema and access
// checks, drains HTTP traffic before releasing downstream resources, and leaves
// the pool open if drain or cleanup times out so in-flight work keeps database
// access until process exit.
package pgapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

// Role selects the PostgreSQL privilege profile opened for a pgapi server.
type Role string

const (
	// App opens a standard application read/write pool via postgres.PreparePool.
	App Role = "app"
	// Webhook opens a least-privilege webhook ingestion pool via postgres.PrepareWebhookPool.
	Webhook Role = "webhook"
	// Reader opens a read-only pool via postgres.PrepareReaderPool; only
	// supported through Profile-based runners so ReaderView checks are enforced.
	Reader Role = "reader"
)

func (r Role) valid() bool {
	return r == App || r == Webhook || r == Reader
}

// Options configures low-level pgapi process startup in Run and RunPrepared.
type Options struct {
	// Owner identifies the binary in stderr lifecycle and pool diagnostics.
	Owner string
	// ServiceName is the OpenTelemetry service name.
	ServiceName string
	// StartupTimeout bounds startup assembly, pool opening, and checks; must be positive.
	StartupTimeout time.Duration
	// Role selects the PostgreSQL pool role (App or Webhook for Run/RunPrepared).
	Role Role
	// Postgres configures the PostgreSQL connection pool.
	Postgres postgres.Config
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config
}

// BuildServer constructs a *web.Server after the PostgreSQL pool and optional
// telemetry have started.
type BuildServer func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error)

// Run opens a PostgreSQL pool for opts.Role (App or Webhook), invokes build to
// create a *web.Server, and manages serving, drain, telemetry flush, and pool
// shutdown. Rejects Role == Reader with ErrConfig.Field("Role", configerr.Unsupported);
// reader services must use Profile-based runners (MainPublicHTTPS, MainLocal, or RunLocal).
func Run(ctx context.Context, opts Options, build BuildServer) error {
	if build == nil {
		return configerr.ErrAssembly
	}
	return RunPrepared(ctx, opts, func(*proc.Scope) (BuildServer, error) { return build, nil })
}

// RunPrepared behaves like Run while executing prepareBeforePool on *proc.Scope
// before opening the PostgreSQL pool so non-database config, TLS, and trust
// errors fail fast. Rejects Role == Reader.
func RunPrepared(ctx context.Context, opts Options, prepareBeforePool func(life *proc.Scope) (BuildServer, error)) error {
	if prepareBeforePool == nil {
		return configerr.ErrAssembly
	}
	if opts.Role == Reader {
		return ErrConfig.Field("Role", configerr.Unsupported)
	}
	return runPrepared(ctx, opts, prepareBeforePool)
}

func (opts Options) preparePool(ctx context.Context) (func() (*pgxpool.Pool, error), error) {
	switch opts.Role {
	case App:
		return postgres.PreparePool(ctx, opts.Owner, opts.Postgres)
	case Webhook:
		return postgres.PrepareWebhookPool(ctx, opts.Owner, opts.Postgres)
	case Reader:
		return postgres.PrepareReaderPool(ctx, opts.Owner, opts.Postgres)
	default:
		return nil, postgres.ErrConfig.Field("Role", configerr.Invalid)
	}
}

type process struct {
	opts              Options
	startTelemetry    func(context.Context) (*telemetry.Handle, error)
	prepareBeforePool func(*proc.Scope) (BuildServer, error)

	db pgrun.Resources
}

func runPrepared(ctx context.Context, opts Options, prepareBeforePool func(*proc.Scope) (BuildServer, error)) error {
	if prepareBeforePool == nil || opts.StartupTimeout <= 0 {
		return configerr.ErrAssembly
	}
	var telCfg telemetry.Config
	if opts.Telemetry != nil {
		telCfg = *opts.Telemetry
	}
	startTelemetry, err := telemetry.Prepare(opts.ServiceName, telCfg)
	if err != nil {
		return err
	}
	if !opts.Role.valid() {
		return postgres.ErrConfig.Field("Role", configerr.Invalid)
	}
	p := process{
		opts:              opts,
		startTelemetry:    startTelemetry,
		prepareBeforePool: prepareBeforePool,
	}
	app := httpassembly.Managed{
		StartupTimeout: opts.StartupTimeout,
		Stopping:       func() { fmt.Fprintln(os.Stderr, opts.Owner, "phase=stopping") },
		Cleanup:        p.cleanup,
	}
	err = app.Run(ctx, p.assemble)
	if err == nil {
		fmt.Fprintln(os.Stderr, opts.Owner, "phase=stopped")
	} else if errors.Is(err, web.ErrDrainTimeout) && p.db.Pool != nil {
		p.reportPool("drain_timeout")
	}
	return err
}

func (p *process) assemble(startup context.Context, life *proc.Scope) (*web.Server, error) {
	openPool, err := p.opts.preparePool(startup)
	if err != nil {
		return nil, err
	}
	build, err := p.prepareBeforePool(life)
	if err != nil {
		return nil, err
	}
	if build == nil {
		return nil, configerr.ErrAssembly
	}

	pool, err := openPool()
	if err != nil {
		return nil, err
	}
	if err := p.db.Start(startup, pool, string(p.opts.Role), p.startTelemetry); err != nil {
		return nil, err
	}
	return build(startup, p.db.Pool, life)
}

func (p *process) cleanup(ctx context.Context, release error) error {
	result := p.db.Close(ctx, release)
	if result.TelemetryFailed {
		fmt.Fprintln(os.Stderr, p.opts.Owner, "phase=telemetry_stopped outcome=failed")
	}
	switch result.Phase {
	case "":
	case "telemetry_skipped":
		fmt.Fprintf(os.Stderr, "%s phase=telemetry_skipped cause=cleanup_timeout acquired=%d\n", p.opts.Owner, p.db.Acquired())
	default:
		p.reportPool(result.Phase)
	}
	return result.Err
}

func (p *process) reportPool(phase string) {
	fmt.Fprintf(os.Stderr, "%s phase=%s acquired=%d\n", p.opts.Owner, phase, p.db.Acquired())
}
