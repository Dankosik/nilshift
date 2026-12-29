package web

import (
	"context"
	"fmt"
	"net/http"
	"slices"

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

var errRoutes = configerr.New("routes")

type stagedRoute struct {
	pattern string
	handler http.Handler
}

func Protect(mux *http.ServeMux, check func(context.Context, []string) error, groups ...Routes) error {
	if mux == nil {
		return configerr.ErrAssembly
	}
	if len(groups) == 0 {
		return errRoutes.WithReason("missing_routes")
	}
	seen := make(map[string]bool)
	var staged []stagedRoute
	for _, group := range groups {
		routes, err := protectGroup(seen, check, group)
		if err != nil {
			return err
		}
		staged = append(staged, routes...)
	}
	for _, route := range staged {
		mux.Handle(route.pattern, route.handler)
	}
	return nil
}

func protectGroup(seen map[string]bool, check func(context.Context, []string) error, group Routes) ([]stagedRoute, error) {
	if group.Register == nil {
		return nil, errRoutes.WithReason("missing_routes")
	}
	if len(group.Policies) == 0 {
		return nil, errRoutes.WithReason("missing_policy")
	}
	remaining := len(group.Policies)
	staged := make([]stagedRoute, 0, remaining)
	var err error
	group.Register(func(pattern, operation string, scopes []string, next http.HandlerFunc) {
		if err != nil {
			return
		}
		route, routeErr := stageRoute(seen, check, group.Policies, pattern, operation, scopes, next)
		if routeErr != nil {
			err = fmt.Errorf("operation %q: %w", operation, routeErr)
			return
		}
		seen[operation] = true
		remaining--
		staged = append(staged, route)
	}, BindingError)
	if err != nil {
		return nil, err
	}
	if remaining != 0 {
		return nil, errRoutes.WithReason("unused_policy")
	}
	return staged, nil
}

func stageRoute(seen map[string]bool, check func(context.Context, []string) error, policies map[string]RoutePolicy, pattern, operation string, scopes []string, next http.HandlerFunc) (stagedRoute, error) {
	p := policies[operation]
	switch {
	case operation == "":
		return stagedRoute{}, errRoutes.WithReason("missing_operation")
	case pattern == "":
		return stagedRoute{}, errRoutes.WithReason("missing_pattern")
	case seen[operation]:
		return stagedRoute{}, errRoutes.WithReason("duplicate_operation")
	case next == nil:
		return stagedRoute{}, errRoutes.WithReason("missing_handler")
	case p.Protect == nil:
		return stagedRoute{}, errRoutes.WithReason("missing_policy")
	case len(scopes) == 0 || slices.Contains(scopes, ""):
		return stagedRoute{}, errRoutes.WithReason("missing_scopes")
	case !slices.Equal(slices.Sorted(slices.Values(scopes)), slices.Sorted(slices.Values(p.Scopes))):
		return stagedRoute{}, errRoutes.WithReason("scope_mismatch")
	}
	h := p.Protect(next)
	if missingHandler(h) {
		return stagedRoute{}, errRoutes.WithReason("missing_policy")
	}
	if check != nil {
		required := slices.Clone(scopes)
		inner := h
		h = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := check(r.Context(), slices.Clone(required)); err != nil {
				Error(w, err)
				return
			}
			inner.ServeHTTP(w, r)
		})
	}
	return stagedRoute{pattern: pattern, handler: h}, nil
}
