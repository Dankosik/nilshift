package bearerapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/bearerhttp"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

var ErrConfig = configerr.New("api")

type Config struct {
	service.Server `yaml:",inline"`
	TLS            web.TLS           `yaml:"TLS"`
	Postgres       postgres.Config   `yaml:"Postgres"`
	Telemetry      *telemetry.Config `yaml:"Telemetry"`
	Identity       struct {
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
	WriteReserve   time.Duration
}

type Settings interface {
	base() Config
	Validate() error
}

func (c Config) base() Config { return c }

type Mount[C Settings] func(*http.ServeMux, *pgxpool.Pool, C, *proc.Scope) (Checks, error)

type Prepare[C Settings] func(C, *proc.Scope) (Mount[C], error)

func Main[C Settings](opts Options, mount Mount[C]) {
	pgapi.Command(opts.Owner, func(ctx context.Context, c C) error { return Run(ctx, opts, c, mount) })
}

func Prepared[C Settings](opts Options, prepare Prepare[C]) {
	pgapi.Command(opts.Owner, func(ctx context.Context, c C) error { return RunPrepared(ctx, opts, c, prepare) })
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
	case opts.WriteReserve <= 0:
		return ErrConfig.Field("WriteReserve", configerr.OutOfRange)
	case c.TimeoutMillis <= opts.WriteReserve.Milliseconds():
		return ErrConfig.Field("TimeoutMillis", configerr.Conflict)
	case c.TLS.CertFile == "":
		return web.ErrConfig.Field("CertFile", configerr.Required)
	case c.TLS.KeyFile == "":
		return web.ErrConfig.Field("KeyFile", configerr.Required)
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

func Run[C Settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	return RunPrepared(ctx, opts, c, func(C, *proc.Scope) (Mount[C], error) { return mount, nil })
}

func RunPrepared[C Settings](ctx context.Context, opts Options, c C, prepare Prepare[C]) error {
	base := c.base()
	if err := opts.validate(base); err != nil {
		return err
	}
	if prepare == nil {
		return configerr.ErrAssembly
	}
	if err := c.Validate(); err != nil {
		return configerr.Validation(err)
	}
	var (
		tls   web.Option
		trust *identity.Trust
		auth  func(http.Handler) http.Handler
		mount Mount[C]
	)
	return pgapi.Run(ctx, pgapi.Options{
		Owner: opts.Owner, ServiceName: opts.ServiceName, StartupTimeout: opts.StartupTimeout, Postgres: base.Postgres, Telemetry: base.Telemetry, Role: pgapi.App,
		Prepare: func(s *proc.Scope) error {
			var err error
			tls, err = web.PrepareTLS(base.TLS)
			if err != nil {
				return err
			}
			trust, auth, err = bearerhttp.Open(s, base.Identity.TrustSource, base.Identity.Profile, opts.Scope)
			if err != nil {
				return err
			}
			mount, err = prepare(c, s)
			if err == nil && mount == nil {
				return configerr.ErrAssembly
			}
			return err
		},
	}, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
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
	})
}

func Failure(err error) (phase, cause string) {
	phase, cause = pgapi.Failure(err)
	if phase == "startup" && errors.Is(err, identity.ErrUnavailable) {
		cause = web.ErrTrust.Error()
	}
	return phase, cause
}
