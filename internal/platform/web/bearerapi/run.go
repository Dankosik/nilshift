// Package bearerapi provides a Layer 2 process runner for TLS 1.3 HTTPS APIs
// backed by PostgreSQL (App role) and OAuth/JWT bearer authentication.
//
// Startup validates HTTPS shutdown bounds, write budgets, TLS certificates,
// bearer trust availability, route scope alignment via web.Protect, and
// PostgreSQL schema/access checks before accepting traffic.
package bearerapi

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
)

// ErrConfig is the component configuration error root shared with pgapi.
var ErrConfig = pgapi.ErrConfig

// Config is the base YAML configuration for a bearer-authenticated PostgreSQL
// HTTPS API. Embed Config in product configuration structs to satisfy Settings.
type Config struct {
	// Config supplies HTTP server, TLS, PostgreSQL, and optional telemetry settings.
	pgapi.Config `yaml:",inline"`
	// Identity configures OIDC/JWT bearer token verification.
	Identity identity.BearerConfig `yaml:"Identity"`
}

// Options configures process identity, optional global bearer scope, startup
// timeout, and write timeout budgets for Main and Run.
type Options struct {
	// Owner identifies the binary in stderr lifecycle diagnostics.
	Owner string
	// ServiceName is the OpenTelemetry service name (validated by telemetry.ValidServiceName).
	ServiceName string
	// Scope is an optional global bearer scope required across protected routes;
	// when non-empty it must satisfy identity.ValidScope.
	Scope string
	// StartupTimeout bounds total process startup and dependency verification;
	// must be positive.
	StartupTimeout time.Duration
	// Writes lists write budgets that must fit within Config.TimeoutMillis.
	Writes []postgres.WriteBudget
}

// Settings constrains configuration types accepted by Main and Run.
// Embed Config in a product configuration struct to satisfy Settings.
type Settings interface {
	base() Config
}

func (c Config) base() Config { return c }

// Validate checks HTTPS server shutdown bounds and, when present, Telemetry
// settings syntax without reading TLS, PostgreSQL, or CA files from disk.
func (c Config) Validate() error {
	return c.Config.Validate()
}

// Mount constructs the API routes and database checks after the PostgreSQL
// pool has been opened.
type Mount[C Settings] func(*pgxpool.Pool, C, *proc.Scope) (API, error)

// BuildAPI constructs the API using an already opened PostgreSQL pool after
// Prepare has validated and attached non-database dependencies.
type BuildAPI func(pool *pgxpool.Pool) (API, error)

// Prepare runs with *proc.Scope before the PostgreSQL pool is opened, allowing
// non-database dependencies and configs to fail fast before dialing Postgres.
type Prepare[C Settings] func(config C, life *proc.Scope) (BuildAPI, error)

// Main is the CLI entry point for a bearer-authenticated PostgreSQL HTTPS API.
// It loads strict YAML configuration C via -f, handles SIGINT/SIGTERM, and
// writes redacted failure diagnostics to stderr on error.
func Main[C Settings](opts Options, mount Mount[C]) {
	MainPrepared(opts, mount.prepare())
}

// MainPrepared behaves like Main but separates pre-pool preparation on
// *proc.Scope from post-pool API construction.
func MainPrepared[C Settings](opts Options, prepareBeforePool Prepare[C]) {
	pgapi.Command(opts.Owner, func(ctx context.Context, c C) error { return runPrepared(ctx, opts, c, prepareBeforePool) })
}

func (opts Options) validate(c Config) error {
	switch {
	case opts.Scope != "" && !identity.ValidScope(opts.Scope):
		return ErrConfig.Field("Scope", configerr.Invalid)
	case !telemetry.ValidServiceName(opts.ServiceName):
		return ErrConfig.Field("ServiceName", configerr.Invalid)
	case opts.StartupTimeout <= 0:
		return ErrConfig.Field("StartupTimeout", configerr.OutOfRange)
	case c.TLS.CertFile == "":
		return web.ErrConfig.Field("CertFile", configerr.Required)
	case c.TLS.KeyFile == "":
		return web.ErrConfig.Field("KeyFile", configerr.Required)
	}
	if err := pgapi.ValidateWrites(c.TimeoutMillis, opts.Writes); err != nil {
		return err
	}
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	return c.Identity.Validate()
}

func (mount Mount[C]) prepare() Prepare[C] {
	if mount == nil {
		return nil
	}
	return func(c C, life *proc.Scope) (BuildAPI, error) {
		return func(pool *pgxpool.Pool) (API, error) {
			return mount(pool, c, life)
		}, nil
	}
}

// Run validates c (including service.ValidateConfig, HTTPS shutdown bounds,
// write budgets, and bearer identity settings) and runs the managed server
// until ctx is canceled or startup/serving fails.
func Run[C Settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	return RunPrepared(ctx, opts, c, mount.prepare())
}

// RunPrepared behaves like Run while executing prepareBeforePool before
// opening the PostgreSQL pool.
func RunPrepared[C Settings](ctx context.Context, opts Options, c C, prepareBeforePool Prepare[C]) error {
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return runPrepared(ctx, opts, c, prepareBeforePool)
}

func runPrepared[C Settings](ctx context.Context, opts Options, c C, prepareBeforePool Prepare[C]) error {
	if prepareBeforePool == nil {
		return configerr.ErrAssembly
	}
	base := c.base()
	if err := opts.validate(base); err != nil {
		return err
	}
	pg := pgapi.Options{
		Owner: opts.Owner, ServiceName: opts.ServiceName, StartupTimeout: opts.StartupTimeout,
		Role: pgapi.App, Postgres: base.Postgres, Telemetry: base.Telemetry,
	}
	return pgapi.RunPrepared(ctx, pg, func(life *proc.Scope) (pgapi.BuildServer, error) {
		tls, err := web.PrepareTLS(base.TLS)
		if err != nil {
			return nil, err
		}
		auth, err := bearerassembly.Attach(life, base.Identity, opts.Scope)
		if err != nil {
			return nil, err
		}
		build, err := prepareBeforePool(c, life)
		if err != nil {
			return nil, err
		}
		if build == nil {
			return nil, configerr.ErrAssembly
		}
		return func(startup context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*web.Server, error) {
			api, err := build(pool)
			if err != nil {
				return nil, err
			}
			return api.server(startup, base.Server, auth, tls)
		}, nil
	})
}

func (api API) server(ctx context.Context, cfg service.Server, auth bearerassembly.Bearer, tls web.Option) (*web.Server, error) {
	mux, authenticate, err := auth.Protect(api.Routes, api.PublicGETs)
	if err != nil {
		return nil, err
	}
	if err := api.Startup(ctx); err != nil {
		return nil, err
	}
	protected, signedPaths, err := api.withSignedPOSTs(ctx, authenticate)
	if err != nil {
		return nil, err
	}
	if len(signedPaths) > 0 {
		if _, err := bearer.ProtectWithReservedPaths(signedPaths, api.Routes...); err != nil {
			return nil, err
		}
	}
	return web.NewWithAuth(ctx, cfg, mux, protected, auth.Ready, tls, web.WithReady(api.Ready), web.WithMiddleware(api.Middleware))
}
