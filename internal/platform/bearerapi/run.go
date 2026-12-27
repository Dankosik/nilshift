package bearerapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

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

func Main[C Settings](opts Options, mount Mount[C]) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := execute(ctx, opts, os.Args[1:], mount)
	stop()
	if err != nil {
		phase, cause := Failure(err)
		fmt.Fprintf(os.Stderr, "%s phase=%s outcome=failed cause=%s\n", opts.Owner, phase, cause)
		os.Exit(1)
	}
}

func execute[C Settings](ctx context.Context, opts Options, args []string, mount Mount[C]) error {
	file, err := service.ParseConfigFlag(opts.Owner, "", args)
	if err != nil {
		return err
	}
	c, err := service.Load[C](file)
	if err != nil {
		return err
	}
	return Run(ctx, opts, c, mount)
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
	if c.Telemetry != nil {
		return c.Telemetry.Validate()
	}
	return nil
}

func Run[C Settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	base := c.base()
	if err := opts.validate(base); err != nil {
		return err
	}
	if mount == nil {
		return configerr.ErrAssembly
	}
	if err := c.Validate(); err != nil {
		return configerr.Validation(err)
	}
	return pgapi.Run(ctx, pgapi.Options{
		Owner: opts.Owner, ServiceName: opts.ServiceName, StartupTimeout: opts.StartupTimeout, Postgres: base.Postgres, Telemetry: base.Telemetry,
	}, func(startup context.Context, pool *pgxpool.Pool) (*web.Server, func(), error) {
		trust, err := identity.OpenTrust(base.Identity.TrustSource)
		if err != nil {
			return nil, nil, err
		}
		mux := http.NewServeMux()
		var checks Checks
		resources, err := proc.Assemble(func(extra *proc.Scope) error {
			if err := extra.OnClose(trust.Close); err != nil {
				return err
			}
			var err error
			checks, err = mount(mux, pool, c, extra)
			return err
		})
		var server *web.Server
		if err == nil {
			server, err = opts.newServer(startup, base, trust, mux, checks, resources)
		}
		return server, resources.Close, err
	})
}

func (opts Options) newServer(
	startup context.Context, base Config, trust *identity.Trust,
	mux *http.ServeMux, checks Checks, resources *proc.Resources,
) (*web.Server, error) {
	if err := checks.startup(startup); err != nil {
		return nil, err
	}
	if err := resources.CheckAccess(startup); err != nil {
		return nil, err
	}
	auth, err := opts.authenticate(trust, base.Identity.Profile)
	if err != nil {
		return nil, err
	}
	auth, err = checks.protect(startup, auth)
	if err != nil {
		return nil, err
	}
	return web.NewWithAuth(startup, base.Server, mux, auth,
		func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		web.WithTLS(base.TLS),
		web.WithReady(checks.ready, func(ctx context.Context) bool { return resources.CheckAccess(ctx) == nil }),
	)
}

func (opts Options) authenticate(trust *identity.Trust, profile identity.Profile) (func(http.Handler) http.Handler, error) {
	if opts.PerRouteScopes {
		return identity.BearerForRoutes(trust, profile)
	}
	return identity.Bearer(trust, profile, opts.Scope)
}

func Failure(err error) (phase, cause string) {
	switch {
	case errors.Is(err, web.ErrDrainTimeout):
		return "shutdown", web.ErrDrainTimeout.Error()
	case errors.Is(err, pgapi.ErrCleanupTimeout):
		return "shutdown", pgapi.ErrCleanupTimeout.Error()
	case errors.Is(err, web.ErrServe):
		return "serve", web.ErrServe.Error()
	default:
		return "startup", startupCause(err)
	}
}

func startupCause(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case pgconn.Timeout(err):
		return "postgres_timeout"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	case errors.Is(err, identity.ErrUnavailable):
		return web.ErrTrust.Error()
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	for _, known := range []error{postgres.ErrTarget, web.ErrTrust, web.ErrListen} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "postgres_timeout"
	case postgres.Unavailable:
		return "postgres_unavailable"
	default:
		return "unexpected_error"
	}
}
