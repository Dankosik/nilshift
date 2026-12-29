package web

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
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
		otelhttp.WithPropagators(propagation.TraceContext{}),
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

type requestKey struct{}

type requestState struct {
	original, routed *http.Request
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.otel == nil {
		Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Del("Tracestate")
	obsReq := &http.Request{
		Method:     standardHTTPMethod(r.Method),
		Proto:      r.Proto,
		ProtoMajor: r.ProtoMajor,
		ProtoMinor: r.ProtoMinor,
		TLS:        r.TLS,
		URL:        &url.URL{},
		Body:       http.NoBody,
	}
	if tp := r.Header.Get("Traceparent"); tp != "" {
		obsReq.Header = http.Header{"Traceparent": {tp}}
	}
	ctx := context.WithValue(r.Context(), requestKey{}, &requestState{original: r})
	s.otel.ServeHTTP(w, obsReq.WithContext(ctx))
}

func (s *Server) handle(w http.ResponseWriter, obsReq *http.Request) {
	start := time.Now()
	ctx := obsReq.Context()
	state, _ := ctx.Value(requestKey{}).(*requestState)
	orig := state.original
	live := !s.withoutProbes && isExactProbe(orig, "/livez")
	ready := !s.withoutProbes && isExactProbe(orig, "/readyz")
	if !live && !ready {
		timeout := timeouts(s.config).request
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > timeout {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
	}
	r := orig.WithContext(ctx)
	labeler, _ := otelhttp.LabelerFromContext(ctx)
	rw := &response{
		ResponseWriter: w,
		labeler:        labeler,
		traceparent:    correlation.Traceparent(ctx),
		unreadBody:     hasHTTP1Body(r),
	}
	defer func() {
		failure := recover()
		explicitAbort := failure == http.ErrAbortHandler //nolint:errorlint // net/http recognizes only the exact panic sentinel.
		panicked := failure != nil && !explicitAbort
		if state.routed != nil {
			r = state.routed
		}
		obsReq.Pattern = r.Pattern
		if obsReq.Method == http.MethodConnect && rw.status == http.StatusTemporaryRedirect &&
			strings.HasPrefix(obsReq.Pattern, "/") && strings.HasSuffix(obsReq.Pattern, "/") {
			obsReq.Pattern = ""
		}
		interrupted := ctx.Err()
		abort := explicitAbort || rw.finalize(interrupted, panicked)
		rw.recordObservation(obsReq, time.Since(start), interrupted, panicked, abort)
		if abort {
			if r.MultipartForm != nil && r.MultipartForm != orig.MultipartForm {
				_ = r.MultipartForm.RemoveAll()
			}
			panic(http.ErrAbortHandler)
		}
		orig.MultipartForm = r.MultipartForm
	}()

	if live {
		r.Pattern = "/livez"
		rw.WriteHeader(http.StatusOK)
		return
	}
	if ready {
		r.Pattern = "/readyz"
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		Problem(rw, http.StatusServiceUnavailable)
		return
	}
	if s.isDraining() {
		Problem(rw, http.StatusServiceUnavailable)
		return
	}
	if ready {
		s.serveReady(ctx, rw)
		return
	}
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = http.MaxBytesReader(rw, r.Body, s.config.MaxBytes)
	}
	s.handler.ServeHTTP(rw, r)
}

func (s *Server) serveReady(parent context.Context, w http.ResponseWriter) {
	ctx, cancel := context.WithTimeout(parent, 250*time.Millisecond)
	defer cancel()
	for _, check := range s.ready {
		if !check(ctx) || ctx.Err() != nil {
			Problem(w, http.StatusServiceUnavailable)
			return
		}
	}
	if ctx.Err() != nil || s.isDraining() {
		Problem(w, http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func isExactProbe(r *http.Request, target string) bool {
	return r.Method == http.MethodGet && r.URL.Path == target && r.URL.EscapedPath() == target
}

func hasHTTP1Body(r *http.Request) bool {
	return r.ProtoMajor == 1 && r.ContentLength != 0
}

func CloseUnread(w http.ResponseWriter, r *http.Request) {
	if hasHTTP1Body(r) {
		w.Header().Set("Connection", "close")
	}
}

func (s *Server) isDraining() bool {
	ctxPtr := s.serveCtx.Load()
	return ctxPtr != nil && (*ctxPtr).Err() != nil
}

func standardHTTPMethod(method string) string {
	switch method {
	case http.MethodConnect, http.MethodDelete, http.MethodGet, http.MethodHead,
		http.MethodOptions, http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodTrace:
		return method
	default:
		return ""
	}
}

func logMethod(method string) string {
	if method == "" {
		return "_OTHER"
	}
	return method
}

type response struct {
	http.ResponseWriter
	labeler     *otelhttp.Labeler
	status      int
	code        string
	traceparent string
	unreadBody  bool
	writeFailed bool
	discardBody bool
}

func (w *response) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func observedResponse(w http.ResponseWriter) *response {
	for {
		switch v := w.(type) {
		case *response:
			return v
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return nil
		}
	}
}

func (w *response) setErrorCode(code string) {
	if w.status != 0 || w.code != "" || code == "" {
		return
	}
	w.code = code
	if w.labeler != nil {
		w.labeler.Add(semconv.ErrorTypeKey.String(code))
	}
}

func (w *response) prepareFinal() {
	if w.traceparent != "" && w.Header().Get("Traceparent") == "" {
		w.Header().Set("Traceparent", w.traceparent)
	}
	w.Header().Set("Cache-Control", "no-store")
	if w.unreadBody {
		w.Header().Set("Connection", "close")
	}
}

func isPlainHTTPError(status int, h http.Header) bool {
	return (status == http.StatusNotFound || status == http.StatusMethodNotAllowed) &&
		h.Get("Content-Type") == "text/plain; charset=utf-8" &&
		h.Get("X-Content-Type-Options") == "nosniff"
}

func (w *response) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	if status < http.StatusOK && status != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	if isPlainHTTPError(status, w.Header()) {
		w.Header().Del("X-Content-Type-Options")
		Problem(w, status)
		w.discardBody = true
		return
	}
	if status >= 400 && status != http.StatusMethodNotAllowed {
		w.Header().Del("Allow")
	}
	if status >= 400 && status != http.StatusUnauthorized {
		w.Header().Del("WWW-Authenticate")
	}
	w.prepareFinal()
	w.ResponseWriter.WriteHeader(status)
	w.status = status
}

func (w *response) Write(body []byte) (int, error) {
	if w.discardBody {
		return len(body), nil
	}
	if w.status == 0 {
		if _, hasType := w.Header()["Content-Type"]; !hasType && len(body) > 0 {
			w.Header().Set("Content-Type", http.DetectContentType(body))
		}
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(body)
	if err != nil || n != len(body) {
		w.writeFailed = true
	}
	return n, err
}

func (w *response) FlushError() error {
	if !supportsFlush(w.ResponseWriter) {
		return http.ErrNotSupported
	}
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.writeFailed = true
	}
	return err
}

func supportsFlush(w http.ResponseWriter) bool {
	for {
		switch v := w.(type) {
		case interface{ FlushError() error }, http.Flusher:
			return true
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return false
		}
	}
}

func (w *response) finalize(interrupted error, panicked bool) (abort bool) {
	if w.status != 0 {
		return panicked
	}
	switch {
	case panicked:
		resetHeaders(w.Header())
		Problem(w, http.StatusInternalServerError)
	case interrupted != nil:
		interruptedRequest(w, interrupted)
	default:
		w.WriteHeader(http.StatusOK)
	}
	return false
}

func (w *response) recordObservation(obsReq *http.Request, elapsed time.Duration, interrupted error, panicked, abort bool) {
	ctx := obsReq.Context()
	span := trace.SpanFromContext(ctx)
	route := "unmatched"
	if idx := strings.IndexByte(obsReq.Pattern, '/'); idx >= 0 {
		route = obsReq.Pattern[idx:]
	}
	if w.code != "" {
		span.SetAttributes(semconv.ErrorTypeKey.String(w.code))
	}
	if abort && panicked {
		span.SetStatus(codes.Error, "panic")
	}

	attrs := make([]slog.Attr, 0, 8)
	attrs = append(attrs,
		slog.String("method", logMethod(obsReq.Method)),
		slog.String("route", route),
		slog.Int("status", w.status),
		slog.Duration("duration", elapsed),
		slog.Bool("panic", panicked),
		slog.Bool("write_failed", w.writeFailed),
	)
	if interrupted != nil && w.status != http.StatusRequestTimeout {
		attrs = append(attrs, slog.String("context", interrupted.Error()))
	}
	if w.code != "" {
		attrs = append(attrs, slog.String("code", w.code))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "http request", attrs...)
}
