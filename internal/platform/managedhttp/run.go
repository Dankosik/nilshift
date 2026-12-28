package managedhttp

import (
	"context"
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

type Mount[C any] func(*http.ServeMux, C, *proc.Scope) error

func MainLocal[C Settings](name, file string, mount Mount[C]) {
	httpassembly.Command(name, file, func(ctx context.Context, c C) error {
		return local(ctx, name, c, mount)
	})
}

func RunLocal[C Settings](ctx context.Context, name string, c C, mount Mount[C]) error {
	if err := c.Validate(); err != nil {
		return configerr.Validation(err)
	}
	return local(ctx, name, c, mount)
}

func local[C Settings](ctx context.Context, name string, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	base := c.local()
	if err := base.Validate(); err != nil {
		return err
	}
	return run(ctx, name, 0, base.Telemetry, mount.build(c, web.LocalServer(base.LocalConfig)))
}

func (mount Mount[C]) build(c C, server service.Server, options ...web.Option) func(context.Context, *proc.Scope) (*web.Server, error) {
	return func(_ context.Context, life *proc.Scope) (*web.Server, error) {
		mux := http.NewServeMux()
		if err := mount(mux, c, life); err != nil {
			return nil, err
		}
		return web.New(server, mux, options...)
	}
}

type HTTPSConfig struct {
	service.Server `yaml:",inline"`
	TLS            web.TLS           `yaml:"TLS"`
	Telemetry      *telemetry.Config `yaml:"Telemetry"`
}

func (c HTTPSConfig) https() HTTPSConfig { return c }

func (c HTTPSConfig) prepare(timeout time.Duration) (web.Option, error) {
	if timeout <= 0 {
		return nil, web.ErrConfig.Field("StartupTimeout", configerr.OutOfRange)
	}
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return nil, err
	}
	return web.PrepareTLS(c.TLS)
}

func MainPublicHTTPS[C interface {
	https() HTTPSConfig
	Validate() error
}](name, file string, startupTimeout time.Duration, mount Mount[C]) {
	httpassembly.Command(name, file, func(ctx context.Context, c C) error {
		if mount == nil {
			return configerr.ErrAssembly
		}
		base := c.https()
		secure, err := base.prepare(startupTimeout)
		if err != nil {
			return err
		}
		return run(ctx, name, startupTimeout, base.Telemetry, mount.build(c, base.Server, secure))
	})
}

type Options struct {
	HTTPSConfig
	ServiceName    string
	StartupTimeout time.Duration
}

type ProtectedMount func(
	startup context.Context,
	mux *http.ServeMux,
	life *proc.Scope,
) (middleware func(http.Handler) http.Handler, trustReady func(context.Context) bool, err error)

func RunProtectedHTTPS(ctx context.Context, opts Options, mount ProtectedMount) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	secure, err := opts.prepare(opts.StartupTimeout)
	if err != nil {
		return err
	}
	return run(ctx, opts.ServiceName, opts.StartupTimeout, opts.Telemetry, func(startup context.Context, life *proc.Scope) (*web.Server, error) {
		mux := http.NewServeMux()
		middleware, trustReady, err := mount(startup, mux, life)
		if err != nil {
			return nil, err
		}
		return web.NewWithAuth(startup, opts.Server, mux, middleware, trustReady, secure)
	})
}

func run(ctx context.Context, name string, timeout time.Duration, telCfg *telemetry.Config, build func(context.Context, *proc.Scope) (*web.Server, error)) error {
	var cfg telemetry.Config
	if telCfg != nil {
		cfg = *telCfg
	}
	start, err := telemetry.Prepare(name, cfg)
	if err != nil {
		return err
	}
	var startup context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		startup, cancel = context.WithTimeout(ctx, timeout)
	} else {
		startup, cancel = context.WithCancel(ctx)
	}
	defer cancel()
	app := httpassembly.Managed{CheckStartup: timeout > 0}
	return app.Run(ctx, startup, cancel, func(life *proc.Scope) (*web.Server, error) {
		if err := startup.Err(); err != nil {
			return nil, err
		}
		if cfg.Enabled {
			tel, err := start(startup)
			if err != nil {
				return nil, err
			}
			if err := life.OnClose(func(cleanup context.Context) error {
				if tel.Shutdown(cleanup, 0) != nil {
					slog.WarnContext(cleanup, "HTTP shutdown", "phase", "telemetry_stopped", "outcome", "failed")
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		return build(startup, life)
	})
}
