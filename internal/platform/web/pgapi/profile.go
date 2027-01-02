package pgapi

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

// Profile defines the database role, reader view requirement, optional default
// configuration file path, and write timeout budgets enforced by Profile-based
// runners.
type Profile struct {
	// Owner identifies the binary in stderr lifecycle diagnostics.
	Owner string
	// ServiceName is the OpenTelemetry service name.
	ServiceName string
	// ConfigFile optionally sets the default YAML config path for Main runners
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	// StartupTimeout bounds startup assembly, pool opening, and checks; must be positive.
	StartupTimeout time.Duration
	// Role selects App, Webhook, or Reader pool privileges.
	Role Role
	// ReaderView names the read-only PostgreSQL view checked by
	// postgres.CheckReaderAccess. Required when Role == Reader and forbidden
	// for other roles.
	ReaderView string
	// Writes lists write timeout budgets validated against Server.TimeoutMillis.
	// Forbidden when Role == Reader.
	Writes []postgres.WriteBudget
}

// ErrConfig is the component configuration error root for pgapi settings.
var ErrConfig = configerr.New("api")

func (p Profile) validate(timeoutMillis int64) error {
	switch {
	case p.StartupTimeout <= 0:
		return configerr.ErrAssembly
	case !p.Role.valid():
		return postgres.ErrConfig.Field("Role", configerr.Invalid)
	case p.Role == Reader && p.ReaderView == "":
		return ErrConfig.Field("ReaderView", configerr.Required)
	case p.Role != Reader && p.ReaderView != "":
		return ErrConfig.Field("ReaderView", configerr.Conflict)
	case p.Role == Reader && len(p.Writes) != 0:
		return ErrConfig.Field("Writes", configerr.Conflict)
	}
	return ValidateWrites(timeoutMillis, p.Writes)
}

// ValidateWrites checks that every write budget in writes is valid and leaves
// sufficient reserve within timeoutMillis. Budget timeout conflicts are
// reported as ErrConfig.Field("TimeoutMillis", configerr.Conflict).
func ValidateWrites(timeoutMillis int64, writes []postgres.WriteBudget) error {
	for _, w := range writes {
		err := w.ValidateTimeout(timeoutMillis)
		if err == nil {
			continue
		}
		if errors.Is(err, budget.ErrTimeoutConflict) {
			return ErrConfig.Field("TimeoutMillis", configerr.Conflict)
		}
		return errors.Join(ErrConfig, err)
	}
	return nil
}

func (p Profile) checks(pool *pgxpool.Pool, product postgres.Checks) postgres.Checks {
	if p.Role != Reader {
		return product
	}
	return postgres.Checks{
		Schema: product.Schema,
		Access: func(ctx context.Context) error {
			if err := postgres.CheckReaderAccess(ctx, pool, p.ReaderView); err != nil || product.Access == nil {
				return err
			}
			return product.Access(ctx)
		},
	}
}

// Mount registers HTTP handlers on mux, attaches process resources to
// *proc.Scope, and returns PostgreSQL startup and readiness checks.
type Mount[C any] func(*http.ServeMux, *pgxpool.Pool, C, *proc.Scope) (postgres.Checks, error)

// BuildAPI registers HTTP handlers on mux using an opened PostgreSQL pool and
// returns PostgreSQL startup and readiness checks.
type BuildAPI func(mux *http.ServeMux, pool *pgxpool.Pool) (postgres.Checks, error)

// Prepare runs with *proc.Scope before the PostgreSQL pool is opened, allowing
// non-database dependencies and config checks to fail fast.
type Prepare[C any] func(config C, life *proc.Scope) (BuildAPI, error)

func (mount Mount[C]) prepare() Prepare[C] {
	if mount == nil {
		return nil
	}
	return func(c C, life *proc.Scope) (BuildAPI, error) {
		return func(mux *http.ServeMux, pool *pgxpool.Pool) (postgres.Checks, error) {
			return mount(mux, pool, c, life)
		}, nil
	}
}

// MainPublicHTTPS is the CLI entry point for an unauthenticated TLS 1.3 HTTPS
// service backed by PostgreSQL. Product configs satisfy Settings by embedding
// Config. Uses profile.ConfigFile as the default config path when non-empty
// (overridable via -f).
func MainPublicHTTPS[C Settings](profile Profile, mount Mount[C]) {
	MainPublicHTTPSPrepared(profile, mount.prepare())
}

// MainPublicHTTPSPrepared behaves like MainPublicHTTPS while running
// prepareBeforePool before opening the PostgreSQL pool.
func MainPublicHTTPSPrepared[C Settings](profile Profile, prepareBeforePool Prepare[C]) {
	Command(profile.Owner, profile.ConfigFile, func(ctx context.Context, c C) error {
		return runPublicHTTPS(ctx, profile, c, prepareBeforePool)
	})
}

// RunPublicHTTPS validates mount, c (including service.ValidateConfig and
// embedded Config checks), and profile, prepares TLS 1.3 certificates, opens
// the PostgreSQL pool, runs startup checks, and serves HTTPS until ctx is
// canceled or an error occurs.
func RunPublicHTTPS[C Settings](ctx context.Context, profile Profile, c C, mount Mount[C]) error {
	return RunPublicHTTPSPrepared(ctx, profile, c, mount.prepare())
}

// RunPublicHTTPSPrepared behaves like RunPublicHTTPS while running
// prepareBeforePool before opening the PostgreSQL pool.
func RunPublicHTTPSPrepared[C Settings](ctx context.Context, profile Profile, c C, prepareBeforePool Prepare[C]) error {
	if prepareBeforePool == nil {
		return configerr.ErrAssembly
	}
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return runPublicHTTPS(ctx, profile, c, prepareBeforePool)
}

// MainLocal is the CLI entry point for a loopback-only HTTP service backed by
// PostgreSQL, loading YAML config C (defaulting to profile.ConfigFile when
// non-empty, overridable via -f).
func MainLocal[C LocalSettings](profile Profile, mount Mount[C]) {
	Command(profile.Owner, profile.ConfigFile, func(ctx context.Context, c C) error {
		return runLocal(ctx, profile, c, mount)
	})
}

// RunLocal validates mount, c, and profile, opens the PostgreSQL pool, runs
// startup checks, and serves loopback HTTP until ctx is canceled or an error
// occurs.
func RunLocal[C LocalSettings](ctx context.Context, profile Profile, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return runLocal(ctx, profile, c, mount)
}

type serverSettings struct {
	server    service.Server
	postgres  postgres.Config
	telemetry *telemetry.Config
	options   []web.Option
}

func runPublicHTTPS[C Settings](ctx context.Context, profile Profile, c C, prepareBeforePool Prepare[C]) error {
	if prepareBeforePool == nil {
		return configerr.ErrAssembly
	}
	cfg := c.base()
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := profile.validate(cfg.TimeoutMillis); err != nil {
		return err
	}
	tlsOpt, err := web.PrepareTLS(cfg.TLS)
	if err != nil {
		return err
	}
	return serve(ctx, profile, serverSettings{
		server:    cfg.Server,
		postgres:  cfg.Postgres,
		telemetry: cfg.Telemetry,
		options:   []web.Option{tlsOpt},
	}, c, prepareBeforePool)
}

func runLocal[C LocalSettings](ctx context.Context, profile Profile, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	cfg := c.local()
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := profile.validate(cfg.TimeoutMillis); err != nil {
		return err
	}
	return serve(ctx, profile, serverSettings{
		server:    web.LocalServer(cfg.LocalConfig),
		postgres:  cfg.Postgres,
		telemetry: cfg.Telemetry,
	}, c, mount.prepare())
}

func serve[C any](ctx context.Context, p Profile, s serverSettings, c C, prepare Prepare[C]) error {
	opts := Options{
		Owner:          p.Owner,
		ServiceName:    p.ServiceName,
		StartupTimeout: p.StartupTimeout,
		Role:           p.Role,
		Postgres:       s.postgres,
		Telemetry:      s.telemetry,
	}
	return runPrepared(ctx, opts, func(life *proc.Scope) (BuildServer, error) {
		build, err := prepare(c, life)
		if err != nil {
			return nil, err
		}
		if build == nil {
			return nil, configerr.ErrAssembly
		}
		return func(startup context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*web.Server, error) {
			return buildProfileServer(startup, p, s, pool, build)
		}, nil
	})
}

func buildProfileServer(startup context.Context, p Profile, s serverSettings, pool *pgxpool.Pool, build BuildAPI) (*web.Server, error) {
	mux := http.NewServeMux()
	product, err := build(mux, pool)
	if err != nil {
		return nil, err
	}
	checks := p.checks(pool, product)
	if err := checks.Startup(startup); err != nil {
		return nil, err
	}
	opts := slices.Concat(s.options, []web.Option{web.WithReady(checks.Ready)})
	return web.New(s.server, mux, opts...)
}
