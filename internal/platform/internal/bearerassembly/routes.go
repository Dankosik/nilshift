package bearerassembly

import (
	"context"
	"maps"
	"net/http"
	"net/url"
	"path"
	"strings"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

var errRoutes = configerr.New("routes")

// ValidLiteralPath reports whether target is a clean, non-root, unescaped
// literal URL path suitable for unauthenticated route bypasses.
func ValidLiteralPath(target string) bool {
	return strings.HasPrefix(target, "/") && target != "/" &&
		path.Clean(target) == target && (&url.URL{Path: target}).EscapedPath() == target
}

// Protected holds a bearer-protected route mux, its authentication middleware
// with any literal bypasses applied, and the recorded protected route patterns
// used to reserve later literal bypass paths in a single registration pass.
type Protected struct {
	Mux        *http.ServeMux
	Middleware func(http.Handler) http.Handler

	patterns []string
	reserved map[string]struct{}
}

// ProtectRoutes validates public literal GET bypasses, protects routes in a
// single registration pass, and returns the resulting Protected assembly.
func (b Bearer) ProtectRoutes(routes []web.Routes, public []web.PublicGET) (Protected, error) {
	if b.Middleware == nil {
		return Protected{}, configerr.ErrAssembly
	}
	var handlers map[string]http.HandlerFunc
	var reserved map[string]struct{}
	var reservedPaths []string
	if len(public) > 0 {
		handlers = make(map[string]http.HandlerFunc, len(public))
		reserved = make(map[string]struct{}, len(public))
		reservedPaths = make([]string, 0, len(public))
		fail := func(reason configerr.Reason) error {
			return web.ErrConfig.Field("PublicGETs", reason)
		}
		for _, entry := range public {
			if err := validateBypass(entry.Path, entry.Handler, nil, reserved, fail); err != nil {
				return Protected{}, err
			}
			handlers[entry.Path] = entry.Handler
			reserved[entry.Path] = struct{}{}
			reservedPaths = append(reservedPaths, entry.Path)
		}
	}
	wrapped, patterns := recordRoutePatterns(routes)
	mux, err := bearer.Protect(wrapped...)
	if err != nil {
		return Protected{}, err
	}
	if err := checkReservedPatterns(*patterns, reservedPaths); err != nil {
		return Protected{}, err
	}
	middleware := b.Middleware
	if len(handlers) > 0 {
		middleware = func(next http.Handler) http.Handler {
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
		}
	}
	return Protected{
		Mux:        mux,
		Middleware: middleware,
		patterns:   *patterns,
		reserved:   reserved,
	}, nil
}

// Protect validates public literal GET bypasses and returns the protected mux
// and authentication middleware.
func (b Bearer) Protect(routes []web.Routes, public []web.PublicGET) (*http.ServeMux, func(http.Handler) http.Handler, error) {
	p, err := b.ProtectRoutes(routes, public)
	if err != nil {
		return nil, nil, err
	}
	return p.Mux, p.Middleware, nil
}

// MountPOSTs builds and validates non-bearer literal POST endpoints, reserves
// them against probes, duplicates, prior bypasses, and the route patterns
// recorded on p, and wraps p.Middleware to dispatch matching unescaped paths
// through a dedicated POST ServeMux. Failed calls leave p unchanged.
func MountPOSTs[F ~func(context.Context) (string, http.Handler, error)](
	ctx context.Context,
	p *Protected,
	builders []F,
	fail func(configerr.Reason) error,
) error {
	if p == nil || p.Middleware == nil || fail == nil {
		return configerr.ErrAssembly
	}
	if len(builders) == 0 {
		return nil
	}
	for _, build := range builders {
		if build == nil {
			return fail(configerr.Invalid)
		}
	}
	targets := make(map[string]struct{}, len(builders))
	paths := make([]string, 0, len(builders))
	notices := http.NewServeMux()
	for _, build := range builders {
		pattern, signed, err := build(ctx)
		if err != nil {
			return err
		}
		target, ok := strings.CutPrefix(pattern, "POST ")
		if !ok {
			return fail(configerr.Invalid)
		}
		if err := validateBypass(target, signed, p.reserved, targets, fail); err != nil {
			return err
		}
		targets[target] = struct{}{}
		paths = append(paths, target)
		notices.Handle(pattern, signed)
	}
	if err := checkReservedPatterns(p.patterns, paths); err != nil {
		return err
	}
	if p.reserved == nil {
		p.reserved = make(map[string]struct{}, len(targets))
	}
	maps.Copy(p.reserved, targets)
	base := p.Middleware
	p.Middleware = func(next http.Handler) http.Handler {
		protected := base(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == r.URL.EscapedPath() {
				if _, ok := targets[r.URL.Path]; ok {
					notices.ServeHTTP(w, r)
					return
				}
			}
			protected.ServeHTTP(w, r)
		})
	}
	return nil
}

func validateBypass(target string, handler http.Handler, existing, batch map[string]struct{}, fail func(configerr.Reason) error) error {
	if web.MissingHandler(handler) || !ValidLiteralPath(target) {
		return fail(configerr.Invalid)
	}
	if target == "/livez" || target == "/readyz" {
		return fail(configerr.Conflict)
	}
	if _, dup := batch[target]; dup {
		return fail(configerr.Conflict)
	}
	if _, overlap := existing[target]; overlap {
		return fail(configerr.Conflict)
	}
	return nil
}

func recordRoutePatterns(routes []web.Routes) ([]web.Routes, *[]string) {
	if len(routes) == 0 {
		return nil, new([]string)
	}
	var patterns []string
	seen := make(map[string]struct{})
	wrapped := make([]web.Routes, len(routes))
	for i, group := range routes {
		wrapped[i] = group
		if group.Register == nil {
			continue
		}
		register := group.Register
		wrapped[i].Register = func(add web.RegisterRoute, onErr web.BindingErrorHandler) {
			register(func(pattern, operation string, scopes []string, next http.HandlerFunc) {
				if idx := strings.IndexByte(pattern, '/'); idx >= 0 {
					pathPattern := pattern[idx:]
					if _, dup := seen[pathPattern]; !dup {
						seen[pathPattern] = struct{}{}
						patterns = append(patterns, pathPattern)
					}
				}
				add(pattern, operation, scopes, next)
			}, onErr)
		}
	}
	return wrapped, &patterns
}

func checkReservedPatterns(pathPatterns, reserved []string) error {
	if len(reserved) == 0 {
		return nil
	}
	for _, pathPattern := range pathPatterns {
		paths := http.NewServeMux()
		paths.Handle(pathPattern, http.NotFoundHandler())
		for _, target := range reserved {
			if target == "" {
				continue
			}
			check := &http.Request{Method: http.MethodGet, URL: &url.URL{Path: target}}
			if _, match := paths.Handler(check); match != "" {
				return errRoutes.WithReason("reserved_path")
			}
		}
	}
	return nil
}
