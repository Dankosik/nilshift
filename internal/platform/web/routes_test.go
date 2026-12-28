package web_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/web"
)

func TestProtectedBindingError(t *testing.T) {
	mux := http.NewServeMux()
	web.MustProtect(mux, func(register web.RegisterRoute, invalid web.BindingErrorHandler) {
		register("GET /items/{id}", "get", []string{"read"}, func(w http.ResponseWriter, r *http.Request) {
			invalid(w, r, errors.New("private-marker"))
		})
	}, map[string]web.RoutePolicy{"get": {Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}})
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/items/bad", http.NoBody))
	checkProblem(t, w, 400, "invalid_request")
}

func TestProtectedRegistration(t *testing.T) {
	mux := http.NewServeMux()
	policies := map[string]web.RoutePolicy{
		"read": {Scopes: []string{"files.read", "account"}, Protect: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Policy", "read")
				next.ServeHTTP(w, r)
			})
		}},
	}
	handler := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	for _, tc := range []struct {
		name, operation string
		scopes          []string
		wantPanic       string
	}{
		{"missing_operation", "", nil, "missing operation ID for GET /missing_operation"},
		{"missing_policy", "delete", nil, `missing route policy middleware for operation "delete" at GET /missing_policy`},
		{"missing_security", "read", nil, `missing contract scopes for operation "read" at GET /missing_security`},
		{"missing_scope", "read", []string{"account"}, `route policy scope mismatch for read GET /missing_scope: expected ["account"], configured ["files.read" "account"]`},
		{"changed_scope", "read", []string{"files.write", "account"}, `route policy scope mismatch for read GET /changed_scope: expected ["files.write" "account"], configured ["files.read" "account"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "/" + tc.name
			defer func() {
				if got := recover(); got != tc.wantPanic {
					t.Errorf("registration panic = %v, want %q", got, tc.wantPanic)
				}
				if _, pattern := mux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)); pattern != "" {
					t.Fatalf("registered refused pattern %s", pattern)
				}
			}()
			web.MustProtect(mux, func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET "+path, tc.operation, tc.scopes, handler)
			}, policies)
		})
	}

	web.MustProtect(mux, func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("GET /files/{id}", "read", []string{"account", "files.read"}, handler)
	}, policies)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodHead, "/files/1", nil))
	if w.Code != http.StatusNoContent || w.Header().Get("X-Policy") != "read" {
		t.Fatalf("HEAD got %d %v", w.Code, w.Header())
	}
}

func TestExactOperationSet(t *testing.T) {
	for _, names := range [][]string{nil, {"read"}, {"read", "read"}, {"read", "other"}} {
		t.Run("reject", func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Errorf("accepted %q", names)
				}
			}()
			p := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}
			web.MustProtect(http.NewServeMux(), func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				for i, name := range names {
					register([]string{"GET /one", "GET /two"}[i], name, p.Scopes, func(http.ResponseWriter, *http.Request) {})
				}
			}, map[string]web.RoutePolicy{"read": p, "write": p})
		})
	}
}
