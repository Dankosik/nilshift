package web

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"time"

	"example.com/backend/internal/platform/internal/drain"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

var (
	// ErrConfig is the component configuration error root for HTTP server settings.
	ErrConfig = configerr.New("http")
	// ErrListen categorizes failures opening the TCP listener.
	ErrListen = service.ErrListen
	// ErrServe categorizes unexpected HTTP serving or shutdown failures.
	ErrServe = service.ErrServe
	// ErrDrainTimeout reports that in-flight HTTP requests did not finish before
	// the graceful drain budget expired.
	ErrDrainTimeout = drain.Timeout("http_drain_timeout")
)

const (
	headerLimit         = time.Second
	writeReserve        = 500 * time.Millisecond
	shutdownDelay       = time.Second
	drainReserve        = 550 * time.Millisecond
	readinessTimeout    = 250 * time.Millisecond
	idleTimeout         = 30 * time.Second
	maxHeaderBytes      = 16 << 10
	maxHeaderValueCount = 100
	// CleanupTimeout is the time reserved at the end of ShutdownWaitMillis for
	// closing downstream dependencies after HTTP draining completes.
	CleanupTimeout = time.Second
)

type serverTimeouts struct {
	request, readHeader, write, tlsAndHeaders time.Duration
}

func timeouts(c service.Server) serverTimeouts {
	request := time.Duration(c.TimeoutMillis) * time.Millisecond
	header := min(request, headerLimit)
	return serverTimeouts{
		request:       request,
		readHeader:    header,
		write:         request + writeReserve,
		tlsAndHeaders: 2 * header,
	}
}

// ValidateHTTPS validates c for HTTPS serving, ensuring ShutdownWaitMillis
// covers readiness withdrawal, TLS/header setup, request write reserve, drain
// reserve, and CleanupTimeout. Returned errors wrap configerr.ErrInvalid.
func ValidateHTTPS(c service.Server) error {
	return validateShutdown(c, true)
}

// LocalServer converts c into a service.Server with ShutdownWaitMillis raised
// if needed to satisfy the minimum HTTP shutdown budget.
func LocalServer(c service.LocalConfig) service.Server {
	cfg := c.Server()
	cfg.ShutdownWaitMillis = max(cfg.ShutdownWaitMillis, minimumShutdown(cfg, false))
	return cfg
}

func minimumShutdown(c service.Server, secure bool) int64 {
	t := timeouts(c)
	setup := shutdownDelay + t.readHeader
	if secure {
		setup = shutdownDelay + t.tlsAndHeaders
	}
	return max(setup, t.write).Milliseconds() + (drainReserve + CleanupTimeout).Milliseconds()
}

func validateShutdown(c service.Server, secure bool) error {
	if err := c.Validate(); err != nil {
		return err
	}
	minimum := minimumShutdown(c, secure)
	if c.ShutdownWaitMillis < minimum {
		return fmt.Errorf("shutdown requires at least %dms for setup, response and cleanup: %w", minimum, ErrConfig.Field("ShutdownWaitMillis", configerr.Conflict))
	}
	return nil
}

type redactedTransportLog struct{}

func (redactedTransportLog) Write(p []byte) (int, error) {
	slog.Error("http_transport_error")
	return len(p), nil
}

type transportContextKey struct{}

func transportServer(c service.Server, next http.Handler) *http.Server {
	t := timeouts(c)
	return &http.Server{
		Handler:                      transportHandler(next, t.request),
		ErrorLog:                     log.New(redactedTransportLog{}, "", 0),
		ReadHeaderTimeout:            t.readHeader,
		ReadTimeout:                  t.request,
		WriteTimeout:                 t.write,
		IdleTimeout:                  idleTimeout,
		MaxHeaderBytes:               maxHeaderBytes,
		MaxHeaderValueCount:          maxHeaderValueCount,
		DisableGeneralOptionsHandler: true,
	}
}

func stripUntrustedTraceHeaders(h http.Header) {
	h.Del("Traceparent")
	h.Del("Tracestate")
	h.Del("Baggage")
}

func transportHandler(next http.Handler, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if r.ContentLength != 0 {
			ctx = context.WithValue(ctx, transportContextKey{}, r.Context())
			deadline, _ := ctx.Deadline()
			_ = http.NewResponseController(w).SetReadDeadline(deadline)
		}
		stripUntrustedTraceHeaders(r.Header)
		req := r.WithContext(ctx)
		next.ServeHTTP(w, req)
		r.MultipartForm = req.MultipartForm
		if hasHTTP1Body(r) && w.Header().Get("Connection") == "close" {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		}
	})
}

func (s *Server) httpServer() *http.Server {
	server := transportServer(s.config, s)
	if s.identity != nil {
		server.Protocols = new(http.Protocols)
		server.Protocols.SetHTTP1(true)
		server.TLSConfig = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{*s.identity},
		}
	}
	return server
}

// Serve binds the configured TCP listener, logs Go runtime metrics, and serves
// HTTP (or TLS 1.3 HTTPS) until ctx is canceled or serving fails, then
// withdraws readiness for 1 s and drains in-flight requests within
// ShutdownWaitMillis minus CleanupTimeout.
func (s *Server) Serve(ctx context.Context) error {
	return s.ServeManaged(ctx, nil)
}

// ServeManaged behaves like Serve and invokes stopping(shutdownDeadline) as
// soon as shutdown begins (before the 1 s readiness withdrawal delay) so
// managed runners can share the exact shutdown deadline with downstream cleanup.
func (s *Server) ServeManaged(ctx context.Context, stopping func(shutdownDeadline time.Time)) error {
	listener, err := s.listen(ctx)
	if err != nil {
		return err
	}
	service.LogRuntime(ctx, "http")
	return s.serveBound(ctx, s.httpServer(), listener, shutdownBudget(s.config), stopping)
}

func (s *Server) validateListen(ctx context.Context) error {
	if s == nil || s.otel == nil {
		return errors.New("HTTP server is not initialized")
	}
	if ctx == nil {
		return errors.New("HTTP server requires a context")
	}
	return nil
}

func (s *Server) listen(ctx context.Context) (net.Listener, error) {
	if err := s.validateListen(ctx); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.config.ListenOn)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, service.ListenerFailure(ErrListen, err)
	}
	return listener, nil
}

// Start binds the TCP listener under startup, launches serving asynchronously
// under lifetime, and waits until the HTTP server enters its accept loop.
//
// If serving terminates while lifetime is still active, cancelLifetime(ErrServe)
// is called. On success, callers shut down the server by canceling lifetime and
// receiving the final result from serveDone.
func (s *Server) Start(lifetime, startup context.Context, cancelLifetime context.CancelCauseFunc) (listener net.Listener, serveDone <-chan error, err error) {
	if lifetime == nil || cancelLifetime == nil {
		return nil, nil, ErrServe
	}
	if err := s.validateListen(startup); err != nil {
		return nil, nil, err
	}
	if err := lifetime.Err(); err != nil {
		return nil, nil, err
	}
	bound, err := s.listen(startup)
	if err != nil {
		return nil, nil, err
	}
	server := s.httpServer()
	started := make(chan struct{})
	server.BaseContext = func(net.Listener) context.Context {
		close(started)
		return context.WithoutCancel(lifetime)
	}
	done := make(chan error, 1)
	go func() {
		done <- s.serveBound(lifetime, server, bound, shutdownBudget(s.config), func(time.Time) {
			if lifetime.Err() == nil {
				cancelLifetime(ErrServe)
			}
		})
	}()
	select {
	case <-started:
		return bound, done, nil
	case err := <-done:
		return nil, nil, err
	case <-startup.Done():
		cancelLifetime(startup.Err())
		return nil, nil, errors.Join(startup.Err(), <-done)
	}
}

func shutdownBudget(c service.Server) time.Duration {
	t := timeouts(c)
	budget := max(t.tlsAndHeaders, t.write) + drainReserve
	wait := time.Duration(c.ShutdownWaitMillis) * time.Millisecond
	return min(budget, max(writeReserve, wait-shutdownDelay-CleanupTimeout))
}

func shutdownServer(parent context.Context, server *http.Server, budget time.Duration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), budget)
	defer cancel()
	err := server.Shutdown(ctx)
	if err == nil {
		return nil
	}
	var drainErr error
	if errors.Is(err, context.DeadlineExceeded) {
		drainErr = ErrDrainTimeout
	}
	return errors.Join(ErrServe, drainErr, err, server.Close())
}

func (s *Server) serveBound(ctx context.Context, server *http.Server, listener net.Listener, budget time.Duration, stopping func(shutdownDeadline time.Time)) error {
	defer func() { _ = listener.Close() }()
	if err := ctx.Err(); err != nil {
		return errors.Join(err, listener.Close())
	}
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.serveCtx.Store(&serveCtx)

	done := make(chan struct{})
	var serveErr error
	go func() {
		defer close(done)
		if server.TLSConfig == nil {
			serveErr = server.Serve(listener)
		} else {
			serveErr = server.ServeTLS(listener, "", "")
		}
	}()

	select {
	case <-ctx.Done():
	case <-done:
	}
	cancel()
	deadline := time.Now().Add(time.Duration(s.config.ShutdownWaitMillis) * time.Millisecond)
	withdraw := time.NewTimer(s.shutdownDelay)
	defer withdraw.Stop()
	if stopping != nil {
		stopping(deadline)
	}
	select {
	case <-done:
	case <-withdraw.C:
	}
	stopErr := shutdownServer(ctx, server, min(budget, time.Until(deadline.Add(-CleanupTimeout))))
	<-done
	if !errors.Is(serveErr, http.ErrServerClosed) {
		return service.ListenerFailure(cmp.Or(stopErr, ErrServe), serveErr)
	}
	return stopErr
}
