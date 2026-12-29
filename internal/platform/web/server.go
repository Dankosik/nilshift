package web

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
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

type TLS struct {
	CertFile string `yaml:"CertFile"`
	KeyFile  string `yaml:"KeyFile"`
}

var ErrTrust = errors.New("trust_unavailable")

type options struct {
	identity       *tls.Certificate
	ready          []func(context.Context) bool
	withoutProbes  bool
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
}

type Option func(*options)

func PrepareTLS(files TLS) (Option, error) {
	cert, err := loadServerCert(files)
	if err != nil {
		return nil, err
	}
	return func(o *options) {
		o.identity = cert
	}, nil
}

func WithReady(checks ...func(context.Context) bool) Option {
	return func(o *options) {
		for _, check := range checks {
			if check != nil {
				o.ready = append(o.ready, check)
			}
		}
	}
}

func (s *Server) AddReadinessCheck(check func(context.Context) error) {
	s.ready = append(s.ready, func(ctx context.Context) bool { return check(ctx) == nil })
}

func WithoutProbes() Option {
	return func(o *options) {
		o.withoutProbes = true
	}
}

func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *options) {
		o.meterProvider = mp
	}
}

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
	if missingHandler(handler) {
		return fmt.Errorf("HTTP server requires a handler: %w", configerr.ErrAssembly)
	}
	return nil
}

func missingHandler(h http.Handler) bool {
	f, ok := h.(http.HandlerFunc)
	return h == nil || ok && f == nil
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

func New(cfg service.Server, handler http.Handler, opts ...Option) (*Server, error) {
	o := parseOptions(opts)
	if err := validateBase(cfg, handler, o.identity != nil); err != nil {
		return nil, err
	}
	return finishServer(cfg, handler, o), nil
}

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
	protected := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if state, ok := r.Context().Value(requestKey{}).(*requestState); ok {
			state.routed = r
		}
		handler.ServeHTTP(w, r)
	}))
	if missingHandler(protected) {
		return nil, configerr.ErrAssembly
	}
	return finishServer(cfg, protected, o), nil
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
	otelOpts := []otelhttp.Option{
		otelhttp.WithPropagators(correlation.TraceparentOnly{}),
		otelhttp.WithRouteTracking(),
	}
	if o.meterProvider != nil {
		otelOpts = append(otelOpts, otelhttp.WithMeterProvider(o.meterProvider))
	}
	if o.tracerProvider != nil {
		otelOpts = append(otelOpts, otelhttp.WithTracerProvider(o.tracerProvider))
	}
	s.otel = otelhttp.NewHandler(otelhttp.RouteMiddleware(http.HandlerFunc(s.handle)), "", otelOpts...)
	return s
}

func loadServerCert(files TLS) (*tls.Certificate, error) {
	cert, err := tlskeypair.Load(files.CertFile, files.KeyFile, ErrConfig)
	if err != nil {
		return nil, err
	}
	if !validServerLeaf(cert.Leaf, time.Now()) {
		return nil, ErrConfig.Field("CertFile", configerr.Invalid)
	}
	return &cert, nil
}

func validServerLeaf(leaf *x509.Certificate, now time.Time) bool {
	if leaf == nil || now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return false
	}
	if len(leaf.ExtKeyUsage) == 0 && len(leaf.UnknownExtKeyUsage) == 0 {
		return true
	}
	return slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) || slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny)
}
