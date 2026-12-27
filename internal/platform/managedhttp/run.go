package managedhttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	service.LocalConfig `yaml:",inline"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
}

func (c Config) local() Config { return c }

type Settings interface {
	local() Config
	Validate() error
}

type Mount[C Settings] func(*http.ServeMux, C, *proc.Scope) error

func Local[C Settings](name, file string, mount Mount[C]) {
	httpassembly.Local(name, file, reason, func(ctx context.Context, c C, mux *http.ServeMux) error {
		return local(ctx, name, c, mux, mount)
	})
}

func RunLocal[C Settings](ctx context.Context, name string, c C, mount Mount[C]) error {
	if err := c.Validate(); err != nil {
		return configerr.Validation(err)
	}
	return local(ctx, name, c, http.NewServeMux(), mount)
}

func local[C Settings](ctx context.Context, name string, c C, mux *http.ServeMux, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	base := c.local()
	if err := base.Validate(); err != nil {
		return err
	}
	return run(ctx, name, 5*time.Second, base.Telemetry, false, func(_ context.Context, life *proc.Scope) (*web.Server, error) {
		if err := mount(mux, c, life); err != nil {
			return nil, err
		}
		return web.New(web.LocalServer(base.LocalConfig), mux, web.WithNoStore())
	})
}

type Options struct {
	ServiceName    string
	StartupTimeout time.Duration
	Telemetry      *telemetry.Config
	Server         service.Server
	TLS            web.TLS
}

type ProtectedMount func(context.Context, *http.ServeMux, *proc.Scope) (func(http.Handler) http.Handler, func(context.Context) bool, error)

func HTTPS(ctx context.Context, opts Options, mount ProtectedMount) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	if opts.StartupTimeout <= 0 {
		return web.ErrConfig.Field("StartupTimeout", configerr.OutOfRange)
	}
	if err := web.ValidateHTTPS(opts.Server); err != nil {
		return err
	}
	secure, err := web.PrepareTLS(opts.TLS)
	if err != nil {
		return err
	}
	return run(ctx, opts.ServiceName, opts.StartupTimeout, opts.Telemetry, true, func(startup context.Context, life *proc.Scope) (*web.Server, error) {
		mux := http.NewServeMux()
		auth, trust, err := mount(startup, mux, life)
		if err != nil {
			return nil, err
		}
		return web.NewWithAuth(startup, opts.Server, mux, auth, trust, secure)
	})
}

func run(ctx context.Context, name string, timeout time.Duration, telCfg *telemetry.Config, checkStartup bool, build func(context.Context, *proc.Scope) (*web.Server, error)) error {
	var cfg telemetry.Config
	if telCfg != nil {
		cfg = *telCfg
	}
	start, err := telemetry.Prepare(name, cfg)
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var (
		server   *web.Server
		tel      *telemetry.Handle
		deadline time.Time
	)
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		if err := startup.Err(); err != nil {
			return err
		}
		var err error
		if cfg.Enabled {
			tel, err = start(startup)
			if err != nil {
				return err
			}
		}
		server, err = build(startup, life)
		return err
	})
	if err == nil && checkStartup {
		err = resources.CheckAccess(startup)
	}
	if err == nil {
		err = startup.Err()
	}
	cancel()
	if err == nil {
		server.Require(resources.CheckAccess)
		err = server.ServeManaged(ctx, func(end time.Time) {
			deadline = end
			resources.Stop()
		})
		if errors.Is(err, web.ErrDrainTimeout) {
			return err
		}
	}
	end := time.Now().Add(web.CleanupTimeout)
	if !deadline.IsZero() && deadline.Before(end) {
		end = deadline
	}
	cleanup, done := context.WithDeadline(context.WithoutCancel(ctx), end)
	defer done()
	release := resources.Close(cleanup)
	if tel != nil && !errors.Is(release, proc.ErrDrain) && !errors.Is(release, proc.ErrCleanupTimeout) {
		remaining := time.Until(end) / 2
		if remaining <= 0 {
			release = errors.Join(release, proc.ErrCleanupTimeout)
		} else if tel.Shutdown(cleanup, remaining) != nil {
			slog.WarnContext(ctx, "HTTP shutdown", "phase", "telemetry_stopped", "outcome", "failed")
		}
	}
	if release != nil && err != nil && !errors.Is(err, web.ErrServe) {
		return &proc.StartupError{Primary: err, Cleanup: release}
	}
	return errors.Join(err, release)
}

func reason(err error) string {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		return reason(failure.Primary) + " cleanup=" + reason(failure.Cleanup)
	}
	for _, cause := range []error{web.ErrDrainTimeout, proc.ErrDrain, proc.ErrCleanupTimeout, proc.ErrCleanup, proc.ErrAssembly, proc.ErrRegistration} {
		if errors.Is(err, cause) {
			return cause.Error()
		}
	}
	return httpassembly.Failure(err)
}
