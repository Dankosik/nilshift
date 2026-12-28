package web

import (
	"fmt"
	"net/http"
	"slices"
)

type RoutePolicy struct {
	Scopes  []string
	Protect func(http.Handler) http.Handler
}

func BindingError(w http.ResponseWriter, _ *http.Request, _ error) {
	Problem(w, http.StatusBadRequest)
}

type (
	RegisterRoute       = func(pattern, operation string, scopes []string, next http.HandlerFunc)
	BindingErrorHandler = func(http.ResponseWriter, *http.Request, error)
	RegisterRoutes      = func(RegisterRoute, BindingErrorHandler)
)

func MustProtect(mux *http.ServeMux, register RegisterRoutes, policies map[string]RoutePolicy) {
	if len(policies) == 0 {
		panic("missing operation policies")
	}
	seen := make(map[string]bool, len(policies))
	register(func(pattern, operation string, scopes []string, next http.HandlerFunc) {
		if seen[operation] {
			panic("duplicate operation ID: " + operation)
		}
		seen[operation] = true
		if operation == "" {
			panic("missing operation ID for " + pattern)
		}
		p := policies[operation]
		if p.Protect == nil {
			panic(fmt.Sprintf("missing route policy middleware for operation %q at %s", operation, pattern))
		}
		if len(scopes) == 0 {
			panic(fmt.Sprintf("missing contract scopes for operation %q at %s", operation, pattern))
		}
		if !slices.Equal(slices.Sorted(slices.Values(scopes)), slices.Sorted(slices.Values(p.Scopes))) {
			panic(fmt.Sprintf("route policy scope mismatch for %s %s: expected %q, configured %q", operation, pattern, scopes, p.Scopes))
		}
		mux.Handle(pattern, p.Protect(next))
	}, BindingError)
	for name := range policies {
		if !seen[name] {
			panic("missing operation: " + name)
		}
	}
}
