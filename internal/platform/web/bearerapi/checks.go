package bearerapi

import (
	"context"
	"net/http"
	"strings"

	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/postgres"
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

func (api API) withSignedPOSTs(ctx context.Context, bearer func(http.Handler) http.Handler) (func(http.Handler) http.Handler, []string, error) {
	if len(api.SignedPOSTs) == 0 {
		return bearer, nil, nil
	}
	for _, build := range api.SignedPOSTs {
		if build == nil {
			return nil, nil, ErrConfig.Field("SignedPOSTs", configerr.Invalid)
		}
	}
	publicPaths := make(map[string]struct{}, len(api.PublicGETs))
	for _, entry := range api.PublicGETs {
		publicPaths[entry.Path] = struct{}{}
	}
	targets := make(map[string]struct{}, len(api.SignedPOSTs))
	paths := make([]string, 0, len(api.SignedPOSTs))
	notices := http.NewServeMux()
	for _, build := range api.SignedPOSTs {
		pattern, signed, err := build(ctx)
		if err != nil {
			return nil, nil, err
		}
		target, ok := strings.CutPrefix(pattern, "POST ")
		if !ok || missingHandler(signed) || !bearerassembly.ValidLiteralPath(target) {
			return nil, nil, ErrConfig.Field("SignedPOSTs", configerr.Invalid)
		}
		if target == "/livez" || target == "/readyz" {
			return nil, nil, ErrConfig.Field("SignedPOSTs", configerr.Conflict)
		}
		if _, dup := targets[target]; dup {
			return nil, nil, ErrConfig.Field("SignedPOSTs", configerr.Conflict)
		}
		if _, overlap := publicPaths[target]; overlap {
			return nil, nil, ErrConfig.Field("SignedPOSTs", configerr.Conflict)
		}
		targets[target] = struct{}{}
		paths = append(paths, target)
		notices.Handle(pattern, signed)
	}
	return func(next http.Handler) http.Handler {
		protected := bearer(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == r.URL.EscapedPath() {
				if _, ok := targets[r.URL.Path]; ok {
					notices.ServeHTTP(w, r)
					return
				}
			}
			protected.ServeHTTP(w, r)
		})
	}, paths, nil
}

func missingHandler(h http.Handler) bool {
	f, ok := h.(http.HandlerFunc)
	return h == nil || ok && f == nil
}
