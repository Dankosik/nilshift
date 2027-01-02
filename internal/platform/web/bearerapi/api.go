package bearerapi

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

// SignedPOST constructs a non-bearer POST endpoint (such as a signed webhook
// receiver) using the startup context. Pattern must have the form
// "POST <literal-path>" distinct from probes, PublicGETs, other SignedPOSTs,
// and protected routes; nil callbacks, non-matching patterns, or nil handlers
// fail startup with ErrConfig.
type SignedPOST func(context.Context) (pattern string, handler http.Handler, err error)

// API describes the protected routes, optional public GET endpoints, optional
// signed POST endpoints, optional HTTP middleware, and PostgreSQL
// startup/readiness checks served by a bearerapi runner.
type API struct {
	// Routes lists the bearer-protected route groups verified via web.Protect.
	Routes []web.Routes
	// PublicGETs optionally exposes unauthenticated literal GET paths.
	PublicGETs []web.PublicGET
	// Checks provides PostgreSQL schema/access checks run at startup and /readyz.
	postgres.Checks
	// SignedPOSTs optionally mounts non-bearer POST endpoints (such as signed
	// webhook receivers). Each callback runs during startup after Checks.Startup.
	SignedPOSTs []SignedPOST
	// Middleware optionally wraps the HTTP handler inside admission, /livez and
	// /readyz probes, timeouts, body limits, panic recovery, and telemetry, and
	// outside bearer authentication, PublicGETs, and SignedPOSTs (for example,
	// CORS preflight handling or custom response headers). Returning a nil
	// handler fails startup with configerr.ErrAssembly.
	Middleware func(http.Handler) http.Handler
}

func (api API) server(ctx context.Context, cfg service.Server, auth bearerassembly.Bearer, tls web.Option) (*web.Server, error) {
	protected, err := auth.Protect(api.Routes, api.PublicGETs)
	if err != nil {
		return nil, err
	}
	if err := api.Startup(ctx); err != nil {
		return nil, err
	}
	if err := api.mountSignedPOSTs(ctx, &protected); err != nil {
		return nil, err
	}
	return web.NewWithAuth(
		ctx,
		cfg,
		protected.Mux,
		protected.Middleware,
		auth.Ready,
		tls,
		web.WithReady(api.Ready),
		web.WithMiddleware(api.Middleware),
	)
}

func (api API) mountSignedPOSTs(ctx context.Context, protected *bearerassembly.Protected) error {
	return bearerassembly.MountPOSTs(ctx, protected, api.SignedPOSTs, func(reason configerr.Reason) error {
		return ErrConfig.Field("SignedPOSTs", reason)
	})
}
