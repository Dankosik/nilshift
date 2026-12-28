package bearerhttp

import (
	"context"
	"net/http"
	"time"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	service.Server `yaml:",inline"`
	TLS            web.TLS               `yaml:"TLS"`
	Identity       identity.BearerConfig `yaml:"Identity"`
	Telemetry      *telemetry.Config     `yaml:"Telemetry"`
}

func (c Config) base() Config { return c }

func Main[C interface {
	base() Config
	Validate() error
}](name string, startup time.Duration, mount func(C, *proc.Scope) ([]web.Routes, error)) {
	httpassembly.Command(name, "", func(ctx context.Context, c C) error {
		if mount == nil {
			return configerr.ErrAssembly
		}
		return Run(ctx, name, startup, c.base(), func(_ context.Context, life *proc.Scope, _ *identity.Trust) ([]web.Routes, error) {
			return mount(c, life)
		})
	})
}

type Mount func(context.Context, *proc.Scope, *identity.Trust) ([]web.Routes, error)

func Run(ctx context.Context, name string, startup time.Duration, c Config, mount Mount) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	if err := c.Identity.Validate(); err != nil {
		return err
	}
	return managedhttp.RunProtectedHTTPS(ctx, managedhttp.Options{
		ServiceName: name, StartupTimeout: startup, Server: c.Server, TLS: c.TLS, Telemetry: c.Telemetry,
	}, func(start context.Context, mux *http.ServeMux, life *proc.Scope) (func(http.Handler) http.Handler, func(context.Context) bool, error) {
		trust, err := trustassembly.AttachTrust(life, c.Identity.TrustSource)
		if err != nil {
			return nil, nil, err
		}
		auth, err := identity.BearerForRoutes(trust, c.Identity.Profile)
		if err != nil {
			return nil, nil, err
		}
		routes, err := mount(start, life, trust)
		if err != nil {
			return nil, nil, err
		}
		if err := identity.Protect(mux, routes...); err != nil {
			return nil, nil, err
		}
		return auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil }, nil
	})
}
