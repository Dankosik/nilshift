package pgapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

// Config is the base YAML configuration for a TLS 1.3 HTTPS service backed by
// PostgreSQL and optional telemetry. Embed Config in product configs for
// MainPublicHTTPS and MainPublicHTTPSPrepared.
type Config struct {
	// Server configures listener, timeout, payload, concurrency, and shutdown bounds.
	service.Server `yaml:",inline"`
	// TLS supplies PEM server certificate and private key paths.
	TLS web.TLS `yaml:"TLS"`
	// Postgres configures the PostgreSQL connection pool.
	Postgres postgres.Config `yaml:"Postgres"`
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

// LocalConfig is the base YAML configuration for a loopback-only HTTP service
// backed by PostgreSQL. Embed LocalConfig in product configs to satisfy
// LocalSettings.
type LocalConfig struct {
	// LocalConfig supplies loopback listener, timeout, payload, and concurrency bounds.
	service.LocalConfig `yaml:",inline"`
	// Postgres configures the PostgreSQL connection pool.
	Postgres postgres.Config `yaml:"Postgres"`
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func (c Config) base() Config { return c }

// Validate checks HTTPS server shutdown bounds and, when present, Telemetry
// settings syntax without reading TLS, PostgreSQL, or CA files from disk.
func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

func (c LocalConfig) local() LocalConfig { return c }

// Validate checks local HTTP server bounds and, when present, Telemetry
// settings syntax without reading CA files from disk.
func (c LocalConfig) Validate() error {
	if err := c.LocalConfig.Validate(); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

// Settings constrains configuration types accepted by MainPublicHTTPS,
// MainPublicHTTPSPrepared, RunPublicHTTPS, and RunPublicHTTPSPrepared. Embed
// Config in a product config struct to satisfy it.
type Settings interface {
	base() Config
}

// LocalSettings constrains configuration types accepted by MainLocal and
// RunLocal. Embed LocalConfig in a product config struct to satisfy it.
type LocalSettings interface {
	local() LocalConfig
}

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
		return publicHTTPS(ctx, profile, c, prepareBeforePool)
	})
}

// RunPublicHTTPS validates c (including service.ValidateConfig and embedded
// Config checks) and profile, prepares TLS 1.3 certificates, opens the
// PostgreSQL pool, runs startup checks, and serves HTTPS until ctx is canceled
// or an error occurs.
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
	return publicHTTPS(ctx, profile, c, prepareBeforePool)
}

func publicHTTPS[C Settings](ctx context.Context, profile Profile, c C, prepareBeforePool Prepare[C]) error {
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
	tls, err := httpassembly.PrepareHTTPS(cfg.Server, cfg.TLS)
	if err != nil {
		return err
	}
	return serve(ctx, profile, cfg, c, prepareBeforePool, tls)
}

// MainLocal is the CLI entry point for a loopback-only HTTP service backed by
// PostgreSQL, loading YAML config C (defaulting to profile.ConfigFile when
// non-empty, overridable via -f).
func MainLocal[C LocalSettings](profile Profile, mount Mount[C]) {
	Command(profile.Owner, profile.ConfigFile, func(ctx context.Context, c C) error {
		return local(ctx, profile, c, mount)
	})
}

// RunLocal validates c and profile, opens the PostgreSQL pool, runs startup
// checks, and serves loopback HTTP until ctx is canceled or an error occurs.
func RunLocal[C LocalSettings](ctx context.Context, profile Profile, c C, mount Mount[C]) error {
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return local(ctx, profile, c, mount)
}

func local[C LocalSettings](ctx context.Context, profile Profile, c C, mount Mount[C]) error {
	cfg := c.local()
	if err := cfg.Validate(); err != nil {
		return err
	}
	base := Config{
		Server:    web.LocalServer(cfg.LocalConfig),
		Postgres:  cfg.Postgres,
		Telemetry: cfg.Telemetry,
	}
	return serve(ctx, profile, base, c, mount.prepare(), nil)
}

func serve[C any](ctx context.Context, p Profile, cfg Config, c C, prepare Prepare[C], tls web.Option) error {
	if prepare == nil {
		return configerr.ErrAssembly
	}
	if err := p.validate(cfg.TimeoutMillis); err != nil {
		return err
	}
	opts := Options{
		Owner:          p.Owner,
		ServiceName:    p.ServiceName,
		StartupTimeout: p.StartupTimeout,
		Role:           p.Role,
		Postgres:       cfg.Postgres,
		Telemetry:      cfg.Telemetry,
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
			mux := http.NewServeMux()
			product, err := build(mux, pool)
			if err != nil {
				return nil, err
			}
			checks := p.checks(pool, product)
			if err := checks.Startup(startup); err != nil {
				return nil, err
			}
			return web.New(cfg.Server, mux, tls, web.WithReady(checks.Ready))
		}, nil
	})
}
