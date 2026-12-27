package bearerapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

var ErrConfig = configerr.New("api")

type Config struct {
	pgapi.Config `yaml:",inline"`
	Identity     struct {
		identity.TrustSource `yaml:",inline"`
		identity.Profile     `yaml:",inline"`
	} `yaml:"Identity"`
}

type Options struct {
	Owner          string
	ServiceName    string
	Scope          string
	PerRouteScopes bool
	StartupTimeout time.Duration
	Writes         []postgres.WriteBudget
}

type Settings interface {
	base() Config
	Validate() error
}

func (c Config) base() Config { return c }

type Mount[C Settings] func(*http.ServeMux, *pgxpool.Pool, C, *proc.Scope) (Checks, error)

type Prepare[C Settings] func(config C, life *proc.Scope) (Mount[C], error)

func Main[C Settings](opts Options, mount Mount[C]) {
	MainPrepared(opts, mount.prepare())
}

func MainPrepared[C Settings](opts Options, prepareBeforePool Prepare[C]) {
	pgapi.Command(opts.Owner, func(ctx context.Context, c C) error { return runPrepared(ctx, opts, c, prepareBeforePool) })
}

func (opts Options) validate(c Config) error {
	switch {
	case opts.PerRouteScopes && opts.Scope != "":
		return ErrConfig.Field("Scope", configerr.Conflict)
	case !opts.PerRouteScopes && !identity.ValidScope(opts.Scope):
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
	for _, writes := range opts.Writes {
		if err := writes.ValidateTimeout(c.TimeoutMillis); err != nil {
			if errors.Is(err, budget.ErrTimeoutConflict) {
				return ErrConfig.Field("TimeoutMillis", configerr.Conflict)
			}
			return errors.Join(ErrConfig, err)
		}
	}
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if err := c.Identity.TrustSource.Validate(); err != nil {
		return err
	}
	if err := c.Identity.Profile.Validate(); err != nil {
		return err
	}

	return nil
}

func (opts Options) authenticate(trust *identity.Trust, profile identity.Profile) (func(http.Handler) http.Handler, error) {
	if opts.PerRouteScopes {
		return identity.BearerForRoutes(trust, profile)
	}
	return identity.Bearer(trust, profile, opts.Scope)
}

func (mount Mount[C]) prepare() Prepare[C] {
	if mount == nil {
		return nil
	}
	return func(C, *proc.Scope) (Mount[C], error) { return mount, nil }
}

func Run[C Settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	return RunPrepared(ctx, opts, c, mount.prepare())
}

func RunPrepared[C Settings](ctx context.Context, opts Options, c C, prepareBeforePool Prepare[C]) error {
	if err := c.Validate(); err != nil {
		return configerr.Validation(err)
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
	return pgapi.RunPrepared(ctx, pgapi.Options{
		Owner: opts.Owner, ServiceName: opts.ServiceName, StartupTimeout: opts.StartupTimeout, Postgres: base.Postgres, Telemetry: base.Telemetry, Role: pgapi.App,
	}, func(life *proc.Scope) (pgapi.BuildServer, error) {
		tls, err := web.PrepareTLS(base.TLS)
		if err != nil {
			return nil, err
		}
		trust, err := trustassembly.AttachTrust(life, base.Identity.TrustSource)
		if err != nil {
			return nil, err
		}
		auth, err := opts.authenticate(trust, base.Identity.Profile)
		if err != nil {
			return nil, err
		}
		mount, err := prepareBeforePool(c, life)
		if err != nil {
			return nil, err
		}
		if mount == nil {
			return nil, configerr.ErrAssembly
		}
		return func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
			mux := http.NewServeMux()
			checks, err := mount(mux, pool, c, life)
			if err != nil {
				return nil, err
			}
			if err := checks.startup(startup); err != nil {
				return nil, err
			}
			protected, err := checks.protect(startup, auth)
			if err != nil {
				return nil, err
			}
			return web.NewWithAuth(startup, base.Server, mux, protected,
				func(ctx context.Context) bool { return trust.Ready(ctx) == nil }, tls, web.WithReady(checks.ready))
		}, nil
	})
}

func Failure(err error) (phase, cause string) {
	phase, cause = pgapi.Failure(err)
	if phase == "startup" && errors.Is(err, identity.ErrUnavailable) {
		cause = web.ErrTrust.Error()
	}
	return phase, cause
}
