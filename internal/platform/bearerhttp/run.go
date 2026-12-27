package bearerhttp

import (
	"context"
	"net/http"
	"time"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	Server    service.Server
	TLS       web.TLS
	Trust     identity.TrustSource
	Profile   identity.Profile
	Telemetry *telemetry.Config
}

type Mount func(*http.ServeMux, *proc.Scope, *identity.Trust) error

func Run(ctx context.Context, name string, startup time.Duration, scope string, c Config, mount Mount) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	if err := c.Trust.Validate(); err != nil {
		return err
	}
	if err := c.Profile.Validate(); err != nil {
		return err
	}
	if !identity.ValidScope(scope) {
		return identity.ErrConfig.Field("Scope", configerr.Invalid)
	}
	return managedhttp.HTTPS(ctx, managedhttp.Options{
		ServiceName: name, StartupTimeout: startup, Server: c.Server, TLS: c.TLS, Telemetry: c.Telemetry,
	}, func(_ context.Context, mux *http.ServeMux, life *proc.Scope) (func(http.Handler) http.Handler, func(context.Context) bool, error) {
		trust, err := identity.OpenTrust(c.Trust)
		if err != nil {
			return nil, nil, err
		}
		if err := life.OwnClose(trust.Close); err != nil {
			return nil, nil, err
		}
		auth, err := identity.Bearer(trust, c.Profile, scope)
		if err != nil {
			return nil, nil, err
		}
		if err := mount(mux, life, trust); err != nil {
			return nil, nil, err
		}
		return auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil }, nil
	})
}
