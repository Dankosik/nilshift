// Package bearerhttp provides a Layer 2 process runner for stateless TLS 1.3
// HTTPS APIs protected by bearer authentication without PostgreSQL.
package bearerhttp

import (
	"context"
	"net/http"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/managedhttp"
)

// Config is the base YAML configuration for a stateless bearer-authenticated
// HTTPS API. Embed Config in product configs to satisfy Settings; HTTPS and
// telemetry validation is inherited from the embedded managedhttp.HTTPSConfig.
type Config struct {
	// HTTPSConfig supplies HTTP server, TLS, and optional telemetry settings.
	managedhttp.HTTPSConfig `yaml:",inline"`
	// Identity configures OIDC/JWT bearer token verification.
	Identity identity.BearerConfig `yaml:"Identity"`
}

// Options configures service identity, optional default configuration path,
// and startup timeout for Main and Run.
type Options struct {
	// ServiceName identifies the executable in diagnostics and telemetry.
	ServiceName string
	// ConfigFile optionally sets the default YAML config path for Main
	// (overridable via -f). When empty, -f is required.
	ConfigFile string
	// StartupTimeout bounds startup assembly and initial trust checks; must be positive.
	StartupTimeout time.Duration
}

// Settings constrains configuration types accepted by Main and Run.
// Embed Config in a product configuration struct to satisfy Settings.
type Settings interface {
	base() Config
}

func (c Config) base() Config { return c }

// API describes the protected route groups, optional unauthenticated GET
// routes, and optional HTTP middleware mounted by a bearerhttp runner.
type API struct {
	// Routes lists bearer-protected route groups verified via web.Protect.
	Routes []web.Routes
	// PublicGETs optionally exposes unauthenticated literal GET paths.
	PublicGETs []web.PublicGET
	// Middleware optionally wraps the HTTP handler inside admission, /livez and
	// /readyz probes, timeouts, body limits, panic recovery, and telemetry, and
	// outside bearer authentication and PublicGETs (for example, CORS preflight
	// handling or custom response headers). Returning a nil handler fails
	// startup with configerr.ErrAssembly.
	Middleware func(http.Handler) http.Handler
}

// Mount builds the API using the startup context, validated configuration C,
// *proc.Scope, and initialized *identity.Trust (which may also be shared with
// outbound delegation clients).
type Mount[C Settings] func(context.Context, C, *proc.Scope, *identity.Trust) (API, error)

// Main is the CLI entry point for a stateless bearer-authenticated HTTPS API.
// It loads strict YAML configuration C (defaulting to opts.ConfigFile when
// non-empty, overridable via -f), handles SIGINT/SIGTERM, and runs until
// shutdown or failure.
func Main[C Settings](opts Options, mount Mount[C]) {
	httpassembly.Command(opts.ServiceName, opts.ConfigFile, func(ctx context.Context, c C) error {
		return runValidated(ctx, opts, c, mount)
	})
}

// Run validates c (including service.ValidateConfig, HTTPS shutdown bounds,
// optional telemetry, and c.Identity) and serves the bearer-protected HTTPS
// API via managedhttp.RunProtectedHTTPS until ctx is canceled or an error
// occurs.
func Run[C Settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return runValidated(ctx, opts, c, mount)
}

func runValidated[C Settings](ctx context.Context, opts Options, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	base := c.base()
	if err := base.Validate(); err != nil {
		return err
	}
	if err := base.Identity.Validate(); err != nil {
		return err
	}
	httpsOpts := managedhttp.Options{
		HTTPSConfig:    base.HTTPSConfig,
		ServiceName:    opts.ServiceName,
		StartupTimeout: opts.StartupTimeout,
	}
	return managedhttp.RunProtectedHTTPS(ctx, httpsOpts, func(start context.Context, life *proc.Scope) (managedhttp.Protected, error) {
		auth, err := bearerassembly.Attach(life, base.Identity, "")
		if err != nil {
			return managedhttp.Protected{}, err
		}
		api, err := mount(start, c, life, auth.Trust)
		if err != nil {
			return managedhttp.Protected{}, err
		}
		protected, err := auth.Protect(api.Routes, api.PublicGETs)
		if err != nil {
			return managedhttp.Protected{}, err
		}
		return managedhttp.Protected{
			Mux:             protected.Mux,
			Middleware:      protected.Middleware,
			OuterMiddleware: api.Middleware,
			TrustReady:      auth.Ready,
		}, nil
	})
}
