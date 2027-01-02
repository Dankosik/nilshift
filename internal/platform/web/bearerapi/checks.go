package bearerapi

import (
	"context"
	"net/http"
	"strings"

	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
)

// API describes the protected routes, optional public GET endpoint, optional
// signed POST endpoint, and PostgreSQL startup/readiness checks served by a
// bearerapi runner.
type API struct {
	// Routes lists the bearer-protected route groups verified via web.Protect.
	Routes []web.Routes
	// PublicGET optionally exposes one unauthenticated GET path.
	PublicGET web.PublicGET
	// Checks provides PostgreSQL schema/access checks run at startup and /readyz.
	postgres.Checks
	// SignedPOST optionally mounts one non-bearer POST endpoint (such as a
	// signed webhook receiver). Pattern must have the form "POST <literal-path>"
	// distinct from PublicGET.Path; non-matching paths or nil handlers fail
	// startup with ErrConfig.
	SignedPOST func(context.Context) (pattern string, handler http.Handler, err error)
}

func (api API) withSignedPOST(ctx context.Context, bearer func(http.Handler) http.Handler) (func(http.Handler) http.Handler, error) {
	if api.SignedPOST == nil {
		return bearer, nil
	}
	pattern, signed, err := api.SignedPOST(ctx)
	if err != nil {
		return nil, err
	}
	target, ok := strings.CutPrefix(pattern, "POST ")
	if !ok || signed == nil || !bearerassembly.ValidLiteralPath(target) || target == api.PublicGET.Path {
		return nil, ErrConfig
	}
	notices := http.NewServeMux()
	notices.Handle(pattern, signed)
	return func(next http.Handler) http.Handler {
		protected := bearer(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == target && r.URL.EscapedPath() == target {
				notices.ServeHTTP(w, r)
				return
			}
			protected.ServeHTTP(w, r)
		})
	}, nil
}
