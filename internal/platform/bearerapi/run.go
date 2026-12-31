package bearerapi

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

var ErrConfig = pgapi.ErrConfig

type Config struct {
	pgapi.Config `yaml:",inline"`
	Identity     identity.BearerConfig `yaml:"Identity"`
}

type Options struct {
	Owner          string
	ServiceName    string
	Scope          string
	StartupTimeout time.Duration
	Writes         []postgres.WriteBudget
}

type Settings interface {
	base() Config
}

func (c Config) base() Config { return c }

type Mount[C Settings] func(*pgxpool.Pool, C, *proc.Scope) (API, error)

type BuildAPI func(pool *pgxpool.Pool) (API, error)

type Prepare[C Settings] func(config C, life *proc.Scope) (BuildAPI, error)

func Main[C Settings](opts Options, mount Mount[C]) {
	MainPrepared(opts, mount.prepare())
}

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

func Run[C Settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	return RunPrepared(ctx, opts, c, mount.prepare())
}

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
	mux, err := bearer.Protect(api.Routes...)
	if err != nil {
		return nil, err
	}
	if err := api.Startup(ctx); err != nil {
		return nil, err
	}
	protected, err := api.withSignedPOST(ctx, auth.Middleware)
	if err != nil {
		return nil, err
	}
	return web.NewWithAuth(ctx, cfg, mux, protected, auth.Ready, tls, web.WithReady(api.Ready))
}
