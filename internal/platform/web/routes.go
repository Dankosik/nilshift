package web

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"example.com/backend/internal/platform/service/configerr"
)

// RoutePolicy defines the required OAuth/bearer scopes and authorization
// middleware for a single protected HTTP operation.
type RoutePolicy struct {
	// Scopes must match the exact set of scopes declared by the route registrar
	// (order-insensitive, non-empty, no blank entries).
	Scopes []string
	// Protect wraps the operation handler with authentication/authorization
	// enforcement; must be non-nil and return a non-nil handler.
	Protect func(http.Handler) http.Handler
}

// BindingError is the default BindingErrorHandler that responds with a redacted
// 400 Bad Request problem document without leaking parameter parsing details.
func BindingError(w http.ResponseWriter, _ *http.Request, _ error) { Problem(w, http.StatusBadRequest) }

type (
	// RegisterRoute registers a single HTTP pattern, operation name, required
	// scope list, and handler function with Protect.
	RegisterRoute = func(pattern, operation string, scopes []string, next http.HandlerFunc)
	// BindingErrorHandler writes an HTTP error response when generated route
	// bindings fail to parse path, query, or header parameters.
	BindingErrorHandler = func(http.ResponseWriter, *http.Request, error)
	// RegisterRoutes invokes RegisterRoute for every operation in a route group.
	RegisterRoutes = func(RegisterRoute, BindingErrorHandler)
)

// Routes pairs a route registration function with the exact set of operation
// policies required by Protect.
type Routes struct {
	// Register emits every protected operation in this group.
	Register RegisterRoutes
	// Policies maps every operation name emitted by Register to its RoutePolicy.
	// Missing or unused entries fail Protect closed.
	Policies map[string]RoutePolicy
}

// PublicGET describes a single unauthenticated GET route registered alongside
// protected routes by higher-level runners.
type PublicGET struct {
	// Path is the URL path pattern served on GET.
	Path string
	// Handler serves requests matching Path.
	Handler http.HandlerFunc
}

var errRoutes = configerr.New("routes")

type stagedRoute struct {
	pattern string
	handler http.Handler
}

type routePlan struct {
	check  func(context.Context, []string) error
	seen   map[string]bool
	routes []stagedRoute
}

// Protect builds a fail-closed *http.ServeMux from one or more Routes groups.
//
// It requires every operation to be unique, non-empty, backed by a matching
// RoutePolicy with identical scope sets and a non-nil middleware, and rejects
// any unused policy entries. When check is non-nil, check(r.Context(), scopes)
// runs before RoutePolicy.Protect on every request and translates errors via
// Error. All assembly failures wrap configerr.ErrInvalid.
func Protect(check func(context.Context, []string) error, groups ...Routes) (*http.ServeMux, error) {
	return ProtectWithReservedPaths(check, nil, groups...)
}

// ProtectWithReservedPaths behaves like Protect and additionally rejects any
// route pattern that matches GET against any non-empty path in reserved,
// returning a configerr.ErrInvalid error with reason "reserved_path".
func ProtectWithReservedPaths(check func(context.Context, []string) error, reserved []string, groups ...Routes) (*http.ServeMux, error) {
	if len(groups) == 0 {
		return nil, errRoutes.WithReason("missing_routes")
	}
	plan := routePlan{check: check, seen: make(map[string]bool)}
	for _, group := range groups {
		if err := plan.add(group); err != nil {
			return nil, err
		}
	}
	mux := http.NewServeMux()
	for _, route := range plan.routes {
		if err := route.register(mux, reserved); err != nil {
			return nil, err
		}
	}
	return mux, nil
}

func (route stagedRoute) register(mux *http.ServeMux, reserved []string) error {
	if err := registerRoutePattern(mux, route.pattern, route.handler); err != nil {
		return err
	}
	conflict, err := conflictsWithReserved(route.pattern, reserved)
	if err != nil {
		return err
	}
	if conflict {
		return errRoutes.WithReason("reserved_path")
	}
	return nil
}

func registerRoutePattern(mux *http.ServeMux, pattern string, handler http.Handler) (err error) {
	defer func() {
		if recover() != nil {
			err = errRoutes.WithReason("invalid_pattern")
		}
	}()
	mux.Handle(pattern, handler)
	return nil
}

func conflictsWithReserved(pattern string, reserved []string) (bool, error) {
	if len(reserved) == 0 {
		return false, nil
	}
	var paths *http.ServeMux
	for _, target := range reserved {
		if target == "" {
			continue
		}
		if paths == nil {
			paths = http.NewServeMux()
			if err := registerRoutePattern(paths, pattern[strings.IndexByte(pattern, '/'):], http.NotFoundHandler()); err != nil {
				return false, err
			}
		}
		check := &http.Request{Method: http.MethodGet, URL: &url.URL{Path: target}}
		if _, match := paths.Handler(check); match != "" {
			return true, nil
		}
	}
	return false, nil
}

func (plan *routePlan) add(group Routes) error {
	if group.Register == nil {
		return errRoutes.WithReason("missing_routes")
	}
	if len(group.Policies) == 0 {
		return errRoutes.WithReason("missing_policy")
	}
	start := len(plan.routes)
	var err error
	group.Register(func(pattern, operation string, scopes []string, next http.HandlerFunc) {
		if err != nil {
			return
		}
		var handler http.Handler
		switch {
		case operation == "":
			err = errRoutes.WithReason("missing_operation")
		case pattern == "":
			err = errRoutes.WithReason("missing_pattern")
		case plan.seen[operation]:
			err = errRoutes.WithReason("duplicate_operation")
		case next == nil:
			err = errRoutes.WithReason("missing_handler")
		default:
			handler, err = group.Policies[operation].wrap(next, scopes, plan.check)
		}
		if err != nil {
			err = fmt.Errorf("operation %q: %w", operation, err)
			return
		}
		plan.seen[operation] = true
		plan.routes = append(plan.routes, stagedRoute{pattern: pattern, handler: handler})
	}, BindingError)
	if err != nil {
		return err
	}
	if len(plan.routes)-start != len(group.Policies) {
		return errRoutes.WithReason("unused_policy")
	}
	return nil
}

func scopesMatch(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

func (p RoutePolicy) wrap(next http.HandlerFunc, scopes []string, check func(context.Context, []string) error) (http.Handler, error) {
	switch {
	case p.Protect == nil:
		return nil, errRoutes.WithReason("missing_policy")
	case len(scopes) == 0 || slices.Contains(scopes, ""):
		return nil, errRoutes.WithReason("missing_scopes")
	case !scopesMatch(scopes, p.Scopes):
		return nil, errRoutes.WithReason("scope_mismatch")
	}
	protected := p.Protect(next)
	if MissingHandler(protected) {
		return nil, errRoutes.WithReason("missing_policy")
	}
	if check == nil {
		return protected, nil
	}
	required := slices.Clone(scopes)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := check(r.Context(), slices.Clone(required)); err != nil {
			Error(w, err)
			return
		}
		protected.ServeHTTP(w, r)
	}), nil
}
