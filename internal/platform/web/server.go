// Package web provides a Layer 1 fail-closed HTTP server, route authorization
// wiring, strict request body and query validators, and RFC 9457 problem JSON
// writers.
//
// Non-loopback listeners require TLS 1.3 via PrepareTLS; loopback listeners
// may serve plaintext HTTP. Built-in /livez and /readyz probes, concurrency
// admission, per-request deadlines, MaxBytesReader limits, Cache-Control:
// no-store, panic recovery, and Traceparent-only propagation are enforced by
// default without requiring the OpenTelemetry metric SDK.
package web

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/tlskeypair"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltrace"
)

// Server is a fail-closed HTTP server providing concurrency admission,
// per-request deadlines, body size bounds, /livez and /readyz probes,
// OpenTelemetry tracing/metrics, and graceful drain.
// Construct with New or NewWithAuth; ServeHTTP is safe for concurrent use.
type Server struct {
	config        service.Server
	identity      *tls.Certificate
	handler       http.Handler
	otel          http.Handler
	slots         chan struct{}
	ready         []func(context.Context) bool
	withoutProbes bool
	shutdownDelay time.Duration
	serveCtx      atomic.Pointer[context.Context]
}

// TLS holds PEM server certificate and private key file paths for PrepareTLS.
type TLS struct {
	// CertFile is the path to the PEM server certificate chain.
	CertFile string `yaml:"CertFile"`
	// KeyFile is the path to the matching PEM private key.
	KeyFile string `yaml:"KeyFile"`
}

// ErrTrust is returned by NewWithAuth when the initial authentication
// readiness check reports that trust material is unavailable.
var ErrTrust = service.ErrTrust

type options struct {
	identity       *tls.Certificate
	ready          []func(context.Context) bool
	middlewares    []func(http.Handler) http.Handler
	withoutProbes  bool
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
}

// Option configures a Server constructed by New or NewWithAuth.
type Option func(*options)

// PrepareTLS loads and validates files as a server TLS certificate/key pair
// (requiring x509.ExtKeyUsageServerAuth when extended key usages are present)
// and returns an Option enabling HTTP/1.1 over TLS 1.3. Errors wrap
// configerr.ErrInvalid under ErrConfig.
func PrepareTLS(files TLS) (Option, error) {
	cert, err := tlskeypair.Load(files.CertFile, files.KeyFile, x509.ExtKeyUsageServerAuth, ErrConfig)
	if err != nil {
		return nil, err
	}
	return func(o *options) {
		o.identity = &cert
	}, nil
}

// WithReady registers readiness checks evaluated sequentially by /readyz under
// a 250 ms timeout. Nil checks are ignored.
func WithReady(checks ...func(context.Context) bool) Option {
	return func(o *options) {
		for _, check := range checks {
			if check != nil {
				o.ready = append(o.ready, check)
			}
		}
	}
}

// WithMiddleware wraps the server's handler inside /livez and /readyz probes,
// concurrency admission, drain rejection, timeouts, body limits, panic
// recovery, and OpenTelemetry instrumentation, and outside authentication
// middleware registered through NewWithAuth. Multiple middlewares execute in
// registration order (first outermost). Nil middlewares are ignored; a
// middleware returning a nil handler fails New or NewWithAuth with
// configerr.ErrAssembly.
func WithMiddleware(middlewares ...func(http.Handler) http.Handler) Option {
	return func(o *options) {
		for _, mw := range middlewares {
			if mw != nil {
				o.middlewares = append(o.middlewares, mw)
			}
		}
	}
}

// AddReadinessCheck appends an error-returning readiness check to s.
// Callers must register all checks before serving requests concurrently.
func (s *Server) AddReadinessCheck(check func(context.Context) error) {
	s.ready = append(s.ready, func(ctx context.Context) bool { return check(ctx) == nil })
}

// WithoutProbes disables built-in /livez and /readyz interception so all paths
// pass through to the server's handler.
func WithoutProbes() Option {
	return func(o *options) {
		o.withoutProbes = true
	}
}

// WithMeterProvider configures the OpenTelemetry MeterProvider used by
// otelhttp instrumentation instead of the global provider.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *options) {
		o.meterProvider = mp
	}
}

// WithTracerProvider configures the OpenTelemetry TracerProvider used by
// otelhttp instrumentation instead of the global provider.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *options) {
		o.tracerProvider = tp
	}
}

func parseOptions(opts []Option) options {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

func validateBase(cfg service.Server, handler http.Handler, hasTLS bool) error {
	if err := validateShutdown(cfg, hasTLS); err != nil {
		return err
	}
	if !hasTLS {
		addr, err := netip.ParseAddrPort(cfg.ListenOn)
		if err != nil || !addr.Addr().IsLoopback() {
			return ErrConfig.Field("TLS", configerr.Required)
		}
	}
	if MissingHandler(handler) {
		return fmt.Errorf("HTTP server requires a handler: %w", configerr.ErrAssembly)
	}
	return nil
}

// MissingHandler reports whether h is nil or a typed-nil http.HandlerFunc.
func MissingHandler(h http.Handler) bool {
	f, ok := h.(http.HandlerFunc)
	return h == nil || ok && f == nil
}

func missingHandler(h http.Handler) bool {
	return MissingHandler(h)
}

func checkAuthStartup(ctx context.Context, middleware func(http.Handler) http.Handler, ready func(context.Context) bool) error {
	if ctx == nil || middleware == nil || ready == nil {
		return configerr.ErrAssembly
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	usable := ready(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if !usable {
		return ErrTrust
	}
	return nil
}

func trackRouted(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if state, ok := r.Context().Value(requestKey{}).(*requestState); ok {
			state.routed = r
		}
		next.ServeHTTP(w, r)
	})
}

func applyMiddlewares(handler http.Handler, middlewares []func(http.Handler) http.Handler) (http.Handler, error) {
	if len(middlewares) == 0 {
		return handler, nil
	}
	wrapped := trackRouted(handler)
	for _, mw := range slices.Backward(middlewares) {
		wrapped = mw(wrapped)
		if MissingHandler(wrapped) {
			return nil, configerr.ErrAssembly
		}
	}
	return wrapped, nil
}

// New validates cfg and handler and returns an initialized Server.
// Non-loopback ListenOn addresses require TLS via PrepareTLS; cfg must satisfy
// shutdown budget bounds, and handler must be non-nil (otherwise returns
// configerr.ErrInvalid or configerr.ErrAssembly).
func New(cfg service.Server, handler http.Handler, opts ...Option) (*Server, error) {
	o := parseOptions(opts)
	if err := validateBase(cfg, handler, o.identity != nil); err != nil {
		return nil, err
	}
	wrapped, err := applyMiddlewares(handler, o.middlewares)
	if err != nil {
		return nil, err
	}
	return finishServer(cfg, wrapped, o), nil
}

// NewWithAuth validates cfg, handler, middleware, and ready, verifies ready(ctx)
// during startup (returning ErrTrust if unusable or ctx.Err() if canceled),
// prepends ready ahead of other readiness checks, and wraps handler with
// middleware while preserving route pattern observation.
func NewWithAuth(
	ctx context.Context,
	cfg service.Server,
	handler http.Handler,
	middleware func(http.Handler) http.Handler,
	ready func(context.Context) bool,
	opts ...Option,
) (*Server, error) {
	o := parseOptions(opts)
	if err := validateBase(cfg, handler, o.identity != nil); err != nil {
		return nil, err
	}
	if err := checkAuthStartup(ctx, middleware, ready); err != nil {
		return nil, err
	}
	o.ready = append([]func(context.Context) bool{ready}, o.ready...)
	protected := middleware(trackRouted(handler))
	if MissingHandler(protected) {
		return nil, configerr.ErrAssembly
	}
	wrapped, err := applyMiddlewares(protected, o.middlewares)
	if err != nil {
		return nil, err
	}
	return finishServer(cfg, wrapped, o), nil
}

func finishServer(cfg service.Server, handler http.Handler, o options) *Server {
	oteltrace.Configure()
	s := &Server{
		config:        cfg,
		identity:      o.identity,
		handler:       handler,
		slots:         make(chan struct{}, cfg.MaxConcurrent),
		ready:         o.ready,
		withoutProbes: o.withoutProbes,
		shutdownDelay: shutdownDelay,
	}
	s.otel = otelhttp.NewHandler(otelhttp.RouteMiddleware(http.HandlerFunc(s.handle)), "",
		otelhttp.WithPropagators(correlation.TraceparentOnly{}),
		otelhttp.WithRouteTracking(),
		otelhttp.WithMeterProvider(o.meterProvider),
		otelhttp.WithTracerProvider(o.tracerProvider),
	)
	return s
}
