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
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/managedhttp"
)

// Config is the base YAML configuration for a stateless bearer-authenticated
// HTTPS API. Embed Config in product configs to satisfy Settings.
type Config struct {
	// Server configures listener, timeout, payload, concurrency, and shutdown bounds.
	service.Server `yaml:",inline"`
	// TLS supplies PEM server certificate and private key paths.
	TLS web.TLS `yaml:"TLS"`
	// Identity configures OIDC/JWT bearer token verification.
	Identity identity.BearerConfig `yaml:"Identity"`
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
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

// Validate checks HTTPS server shutdown bounds and, when present, Telemetry
// settings syntax without reading TLS or CA files from disk.
func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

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
	return managedhttp.RunProtectedHTTPS(ctx, managedhttp.Options{
		ServiceName: opts.ServiceName, StartupTimeout: opts.StartupTimeout,
		Server: base.Server, TLS: base.TLS, Telemetry: base.Telemetry,
	}, func(start context.Context, life *proc.Scope) (managedhttp.Protected, error) {
		auth, err := bearerassembly.Attach(life, base.Identity, "")
		if err != nil {
			return managedhttp.Protected{}, err
		}
		api, err := mount(start, c, life, auth.Trust)
		if err != nil {
			return managedhttp.Protected{}, err
		}
		mux, middleware, err := auth.Protect(api.Routes, api.PublicGETs)
		if err != nil {
			return managedhttp.Protected{}, err
		}
		return managedhttp.Protected{Mux: mux, Middleware: middleware, OuterMiddleware: api.Middleware, TrustReady: auth.Ready}, nil
	})
}
