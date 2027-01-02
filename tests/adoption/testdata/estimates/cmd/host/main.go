package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/estimatehttp"
	"example.com/backend/estimates"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
)

func main() {
	pgapi.Command("estimates", "", run)
}

func run(ctx context.Context, c pgapi.LocalConfig) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, host, err := proc.Open(startup, web.CleanupTimeout, func(ctx context.Context, life *proc.Scope) (*pgxpool.Pool, error) {
		pool, err := postgres.NewPool(ctx, "estimates", c.Postgres)
		if err != nil {
			return nil, err
		}
		if err := life.OnClose(func(ctx context.Context) error { return postgres.ClosePool(ctx, pool) }); err != nil {
			return nil, err
		}
		var config telemetry.Config
		if c.Telemetry != nil {
			config = *c.Telemetry
		}
		sdk, err := telemetry.Start(ctx, "finance", config)
		if err != nil {
			return nil, err
		}
		return pool, life.OnClose(func(ctx context.Context) error { return sdk.Shutdown(ctx, 0) })
	})
	if err != nil {
		return err
	}
	svc, resources, err := open(startup, pool, c.TimeoutMillis)
	cancel()
	if err == nil {
		err = serve(ctx, c, svc, resources)
	}
	cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer done()
	if resources != nil && proc.CanReleaseDependencies(err, web.ErrDrainTimeout) {
		err = errors.Join(err, resources.Close(cleanup))
	}
	if !proc.CanReleaseDependencies(err, web.ErrDrainTimeout) {
		return err
	}
	return proc.ServerResult(err, host.Close(cleanup), service.ErrServe)
}

func open(startup context.Context, pool *pgxpool.Pool, timeoutMillis int64) (estimates.Service, *proc.Resources, error) {
	return proc.Open(startup, web.CleanupTimeout, func(ctx context.Context, life *proc.Scope) (estimates.Service, error) {
		s, checks, err := estimates.Attach(life, pool, timeoutMillis)
		if err != nil {
			return s, err
		}
		if err := checks.Schema(ctx); err != nil {
			return s, err
		}
		return s, life.Require(checks.Access)
	})
}

func serve(ctx context.Context, c pgapi.LocalConfig, svc estimates.Service, resources *proc.Resources) error {
	routes, err := estimatehttp.Routes(svc, c.MaxBytes)
	if err != nil {
		return err
	}
	handler, err := web.APIHandler(admit(ctx.Done(), c.MaxConcurrent, resources, routes))
	if err != nil {
		return err
	}
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	srv := http.Server{
		ReadHeaderTimeout: time.Second, ReadTimeout: timeout, WriteTimeout: timeout + time.Second, IdleTimeout: 30 * time.Second,
		DisableGeneralOptionsHandler: true,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			request, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			request, span := correlation.StartAttempt(request, correlation.Attempt{Scope: "finance", Name: "request"})
			defer span.End()
			handler.ServeHTTP(w, r.WithContext(request))
		}),
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", c.ListenOn)
	if err != nil {
		return service.ListenerFailure(service.ErrListen, err)
	}
	service.LogRuntime(ctx, "http")
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(ln) }()
	var result error
	select {
	case <-ctx.Done():
		resources.Stop()
		<-time.After(500 * time.Millisecond)
	case result = <-stopped:
		resources.Stop()
	}
	drain, done := context.WithTimeout(context.WithoutCancel(ctx), timeout+time.Second)
	defer done()
	if err := srv.Shutdown(drain); err != nil {
		return errors.Join(web.ErrDrainTimeout, err, result)
	}
	if result == nil {
		result = <-stopped
	}
	if !errors.Is(result, http.ErrServerClosed) {
		return service.ListenerFailure(service.ErrServe, result)
	}
	return nil
}

func admit(stopping <-chan struct{}, limit int, resources *proc.Resources, next http.Handler) http.Handler {
	slots := make(chan struct{}, limit)
	draining := func() bool {
		select {
		case <-stopping:
			return true
		default:
			return false
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.EscapedPath() == "/livez" {
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			web.Problem(w, http.StatusServiceUnavailable)
			return
		}
		if draining() {
			web.Problem(w, http.StatusServiceUnavailable)
			return
		}
		if r.Method == http.MethodGet && r.URL.EscapedPath() == "/readyz" {
			ctx, cancel := context.WithTimeout(r.Context(), 250*time.Millisecond)
			defer cancel()
			if resources.CheckAccess(ctx) != nil || draining() {
				web.Problem(w, http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
