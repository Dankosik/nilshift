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

func (b Bearer) Protect(routes []web.Routes, public []web.PublicGET) (*http.ServeMux, func(http.Handler) http.Handler, error) {
	if len(public) == 0 {
		mux, err := bearer.Protect(routes...)
		return mux, b.Middleware, err
	}
	handlers := make(map[string]http.HandlerFunc, len(public))
	reserved := make([]string, 0, len(public))
	for _, entry := range public {
		target := entry.Path
		if entry.Handler == nil || !ValidLiteralPath(target) {
			return nil, nil, web.ErrConfig.Field("PublicGETs", configerr.Invalid)
		}
		if target == "/livez" || target == "/readyz" {
			return nil, nil, web.ErrConfig.Field("PublicGETs", configerr.Conflict)
		}
		if _, dup := handlers[target]; dup {
			return nil, nil, web.ErrConfig.Field("PublicGETs", configerr.Conflict)
		}
		handlers[target] = entry.Handler
		reserved = append(reserved, target)
	}
	mux, err := bearer.ProtectWithReservedPaths(reserved, routes...)
	if err != nil {
		return nil, nil, err
	}
	return mux, func(next http.Handler) http.Handler {
		protected := b.Middleware(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == r.URL.EscapedPath() {
				if handler, ok := handlers[r.URL.Path]; ok {
					r.Pattern = "GET " + r.URL.Path
					handler(w, r)
					return
				}
			}
			protected.ServeHTTP(w, r)
		})
	}, nil
}
