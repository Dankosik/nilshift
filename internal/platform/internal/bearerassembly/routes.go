package bearerassembly

import (
	"net/http"
	"net/url"
	"path"
	"strings"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func ValidLiteralPath(target string) bool {
	return strings.HasPrefix(target, "/") && target != "/" &&
		path.Clean(target) == target && (&url.URL{Path: target}).EscapedPath() == target
}

func (b Bearer) Protect(routes []web.Routes, public web.PublicGET) (*http.ServeMux, func(http.Handler) http.Handler, error) {
	if public.Path == "" && public.Handler == nil {
		mux, err := bearer.Protect(routes...)
		return mux, b.Middleware, err
	}
	target := public.Path
	if public.Handler == nil || !ValidLiteralPath(target) {
		return nil, nil, web.ErrConfig.Field("PublicGET", configerr.Invalid)
	}
	if target == "/livez" || target == "/readyz" {
		return nil, nil, web.ErrConfig.Field("PublicGET", configerr.Conflict)
	}
	mux, err := bearer.ProtectWithReservedPath(target, routes...)
	if err != nil {
		return nil, nil, err
	}
	return mux, func(next http.Handler) http.Handler {
		protected := b.Middleware(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.EscapedPath() == target {
				r.Pattern = "GET " + target
				public.Handler(w, r)
				return
			}
			protected.ServeHTTP(w, r)
		})
	}, nil
}
