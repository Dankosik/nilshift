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

type RoutePolicy struct {
	Scopes  []string
	Protect func(http.Handler) http.Handler
}

func BindingError(w http.ResponseWriter, _ *http.Request, _ error) { Problem(w, http.StatusBadRequest) }

type (
	RegisterRoute       = func(pattern, operation string, scopes []string, next http.HandlerFunc)
	BindingErrorHandler = func(http.ResponseWriter, *http.Request, error)
	RegisterRoutes      = func(RegisterRoute, BindingErrorHandler)
)

type Routes struct {
	Register RegisterRoutes
	Policies map[string]RoutePolicy
}

type PublicGET struct {
	Path    string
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

func Protect(check func(context.Context, []string) error, groups ...Routes) (*http.ServeMux, error) {
	return ProtectWithReservedPath(check, "", groups...)
}

func ProtectWithReservedPath(check func(context.Context, []string) error, reserved string, groups ...Routes) (*http.ServeMux, error) {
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

func (route stagedRoute) register(mux *http.ServeMux, reserved string) (err error) {
	defer func() {
		if recover() != nil {
			err = errRoutes.WithReason("invalid_pattern")
		}
	}()
	mux.Handle(route.pattern, route.handler)
	if reserved != "" {
		paths := http.NewServeMux()
		paths.Handle(route.pattern[strings.IndexByte(route.pattern, '/'):], http.NotFoundHandler())
		check := &http.Request{Method: http.MethodGet, URL: &url.URL{Path: reserved}}
		if _, match := paths.Handler(check); match != "" {
			return errRoutes.WithReason("reserved_path")
		}
	}
	return nil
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

func (p RoutePolicy) wrap(next http.HandlerFunc, scopes []string, check func(context.Context, []string) error) (http.Handler, error) {
	switch {
	case p.Protect == nil:
		return nil, errRoutes.WithReason("missing_policy")
	case len(scopes) == 0 || slices.Contains(scopes, ""):
		return nil, errRoutes.WithReason("missing_scopes")
	case !slices.Equal(slices.Sorted(slices.Values(scopes)), slices.Sorted(slices.Values(p.Scopes))):
		return nil, errRoutes.WithReason("scope_mismatch")
	}
	protected := p.Protect(next)
	if missingHandler(protected) {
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
