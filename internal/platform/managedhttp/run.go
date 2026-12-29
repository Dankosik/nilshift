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
}

type Mount[C any] func(*http.ServeMux, C, *proc.Scope) error

func MainLocal[C Settings](name, file string, mount Mount[C]) {
	httpassembly.Command(name, file, func(ctx context.Context, c C) error {
		return local(ctx, name, c, mount)
	})
}

func RunLocal[C Settings](ctx context.Context, name string, c C, mount Mount[C]) error {
	if err := service.ValidateConfig(&c); err != nil {
		return err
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

func (mount Mount[C]) build(c C, server service.Server, options ...web.Option) httpassembly.BuildServer {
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
	return httpassembly.PrepareHTTPS(c.Server, c.TLS)
}

func MainPublicHTTPS[C interface{ https() HTTPSConfig }](name, file string, startupTimeout time.Duration, mount Mount[C]) {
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

type Protected struct {
	Mux        *http.ServeMux
	Middleware func(http.Handler) http.Handler
	TrustReady func(context.Context) bool
}

type ProtectedMount func(startup context.Context, life *proc.Scope) (Protected, error)

func RunProtectedHTTPS(ctx context.Context, opts Options, mount ProtectedMount) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	secure, err := opts.prepare(opts.StartupTimeout)
	if err != nil {
		return err
	}
	build := func(startup context.Context, life *proc.Scope) (*web.Server, error) {
		api, err := mount(startup, life)
		if err != nil {
			return nil, err
		}
		if api.Mux == nil {
			return nil, configerr.ErrAssembly
		}
		return web.NewWithAuth(startup, opts.Server, api.Mux, api.Middleware, api.TrustReady, secure)
	}
	return run(ctx, opts.ServiceName, opts.StartupTimeout, opts.Telemetry, build)
}

func run(ctx context.Context, name string, timeout time.Duration, telCfg *telemetry.Config, build httpassembly.BuildServer) error {
	var cfg telemetry.Config
	if telCfg != nil {
		cfg = *telCfg
	}
	start, err := telemetry.Prepare(name, cfg)
	if err != nil {
		return err
	}
	app := httpassembly.Managed{StartupTimeout: timeout}
	return app.Run(ctx, func(startup context.Context, life *proc.Scope) (*web.Server, error) {
		if err := startup.Err(); err != nil {
			return nil, err
		}
		if cfg.Enabled {
			if err := attachTelemetry(startup, life, start); err != nil {
				return nil, err
			}
		}
		return build(startup, life)
	})
}

func attachTelemetry(ctx context.Context, life *proc.Scope, start func(context.Context) (*telemetry.Handle, error)) error {
	tel, err := start(ctx)
	if err != nil {
		return err
	}
	return life.OnClose(func(cleanup context.Context) error {
		if tel.Shutdown(cleanup, 0) != nil {
			slog.WarnContext(cleanup, "HTTP shutdown", "phase", "telemetry_stopped", "outcome", "failed")
		}
		return nil
	})
}
