package managedhttp

import (
	"context"
	"net/http"
	"time"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

// HTTPSConfig is the base YAML configuration for a managed TLS 1.3 HTTPS
// service without PostgreSQL.
type HTTPSConfig struct {
	// Server configures listener, timeout, payload, concurrency, and shutdown bounds.
	service.Server `yaml:",inline"`
	// TLS supplies PEM server certificate and private key paths.
	TLS web.TLS `yaml:"TLS"`
	// Telemetry optionally configures OTLP/HTTPS trace and metric export.
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

func (c HTTPSConfig) https() HTTPSConfig { return c }

// Validate checks HTTPS server shutdown bounds and, when present, Telemetry
// settings syntax without reading TLS or CA files from disk.
func (c HTTPSConfig) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

func (c HTTPSConfig) prepare(timeout time.Duration) (web.Option, error) {
	if timeout <= 0 {
		return nil, web.ErrConfig.Field("StartupTimeout", configerr.OutOfRange)
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return web.PrepareTLS(c.TLS)
}

// HTTPSSettings constrains configuration types accepted by MainPublicHTTPS and
// RunPublicHTTPS. Embed HTTPSConfig in a product configuration struct to
// satisfy HTTPSSettings.
type HTTPSSettings interface {
	https() HTTPSConfig
}

// MainPublicHTTPS is the CLI entry point for an unauthenticated TLS 1.3 HTTPS
// service. Product configs satisfy HTTPSSettings by embedding HTTPSConfig.
// startupTimeout must be positive.
func MainPublicHTTPS[C HTTPSSettings](name, file string, startupTimeout time.Duration, mount Mount[C]) {
	httpassembly.Command(name, file, func(ctx context.Context, c C) error {
		return runPublicHTTPS(ctx, name, startupTimeout, c, mount)
	})
}

// RunPublicHTTPS validates mount and c (including service.ValidateConfig and
// embedded HTTPSConfig checks), prepares TLS 1.3 certificates, starts optional
// telemetry when enabled, runs mount to wire routes and resources onto
// *proc.Scope, checks required dependencies before listening, and serves HTTPS
// until ctx is canceled or an error occurs.
func RunPublicHTTPS[C HTTPSSettings](ctx context.Context, name string, startupTimeout time.Duration, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	if err := service.ValidateConfig(&c); err != nil {
		return err
	}
	return runPublicHTTPS(ctx, name, startupTimeout, c, mount)
}

func runPublicHTTPS[C HTTPSSettings](ctx context.Context, name string, startupTimeout time.Duration, c C, mount Mount[C]) error {
	if mount == nil {
		return configerr.ErrAssembly
	}
	base := c.https()
	secure, err := base.prepare(startupTimeout)
	if err != nil {
		return err
	}
	return run(
		ctx,
		name,
		base.Telemetry,
		httpassembly.Managed{StartupTimeout: startupTimeout},
		mount.build(c, base.Server, secure),
	)
}

// Options configures RunProtectedHTTPS with HTTPS server settings, TLS
// certificates, optional telemetry, service name, and startup timeout.
type Options struct {
	// HTTPSConfig provides server bounds, TLS files, and optional telemetry.
	HTTPSConfig
	// ServiceName is the OpenTelemetry service name.
	ServiceName string
	// StartupTimeout bounds startup assembly and trust checks; must be positive.
	StartupTimeout time.Duration
}

// Protected bundles the route multiplexer, authentication middleware, optional
// outer HTTP middleware, and trust readiness probe returned by ProtectedMount
// for web.NewWithAuth.
type Protected struct {
	// Mux serves the protected routes; must be non-nil.
	Mux *http.ServeMux
	// Middleware wraps Mux with authentication enforcement; must be non-nil.
	Middleware func(http.Handler) http.Handler
	// OuterMiddleware optionally wraps the authenticated handler inside
	// admission, probes, timeouts, body limits, panic recovery, and telemetry,
	// and outside Middleware (for example, CORS preflight or response headers).
	OuterMiddleware func(http.Handler) http.Handler
	// TrustReady checks authentication trust availability at startup and /readyz;
	// must be non-nil.
	TrustReady func(context.Context) bool
}

// ProtectedMount builds a Protected handler bundle under startup and attaches
// any owned dependencies to *proc.Scope.
type ProtectedMount func(startup context.Context, life *proc.Scope) (Protected, error)

// RunProtectedHTTPS validates HTTPS/TLS settings and optional telemetry, runs
// mount within *proc.Scope, builds an authenticated server via web.NewWithAuth,
// and serves until ctx is canceled or an error occurs.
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
		return web.NewWithAuth(startup, opts.Server, api.Mux, api.Middleware, api.TrustReady, secure, web.WithMiddleware(api.OuterMiddleware))
	}
	return run(ctx, opts.ServiceName, opts.Telemetry, httpassembly.Managed{StartupTimeout: opts.StartupTimeout}, build)
}
