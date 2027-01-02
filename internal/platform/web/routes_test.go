package web_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestProtectedRegistration(t *testing.T) {
	policy := web.RoutePolicy{Scopes: []string{"files.read", "account"}, Protect: func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Policy", "read")
			next.ServeHTTP(w, r)
		})
	}}
	okHandler := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	routes := func(op string, scopes ...string) web.Routes {
		return web.Routes{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /files/{id}", op, scopes, okHandler)
			},
			Policies: map[string]web.RoutePolicy{"read": policy},
		}
	}
	nilProtect := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(http.Handler) http.Handler { return nil }}
	emptyScope := web.RoutePolicy{Scopes: []string{""}, Protect: func(h http.Handler) http.Handler { return h }}
	for _, tc := range []struct {
		name, reason string
		check        func(context.Context, []string) error
		routes       []web.Routes
	}{
		{"no_groups", "missing_routes", nil, nil},
		{"nil_register", "missing_routes", nil, []web.Routes{{}}},
		{"empty_group", "missing_policy", nil, []web.Routes{{Register: func(web.RegisterRoute, web.BindingErrorHandler) {}}}},
		{"missing_pattern", "missing_pattern", nil, []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("", "read", []string{"files.read", "account"}, okHandler)
			},
			Policies: map[string]web.RoutePolicy{"read": policy},
		}}},
		{"missing_handler", "missing_handler", nil, []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /files/{id}", "read", []string{"files.read", "account"}, nil)
			},
			Policies: map[string]web.RoutePolicy{"read": policy},
		}}},
		{"nil_protected_handler", "missing_policy", func(context.Context, []string) error { return nil }, []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /files/{id}", "read", []string{"read"}, okHandler)
			},
			Policies: map[string]web.RoutePolicy{"read": nilProtect},
		}}},
		{"missing_operation", "missing_operation", nil, []web.Routes{routes("")}},
		{"missing_policy", "missing_policy", nil, []web.Routes{routes("delete")}},
		{"missing_scopes", "missing_scopes", nil, []web.Routes{routes("read")}},
		{"empty_scope_token", "missing_scopes", nil, []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /files/{id}", "read", []string{""}, okHandler)
			},
			Policies: map[string]web.RoutePolicy{"read": emptyScope},
		}}},
		{"nil_handler_func", "missing_policy", nil, []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /one", "read", []string{"read"}, okHandler)
			},
			Policies: map[string]web.RoutePolicy{"read": {Scopes: []string{"read"}, Protect: func(http.Handler) http.Handler { return http.HandlerFunc(nil) }}},
		}}},
		{"scope_mismatch_missing", "scope_mismatch", nil, []web.Routes{routes("read", "account")}},
		{"scope_mismatch_changed", "scope_mismatch", nil, []web.Routes{routes("read", "files.write", "account")}},
		{"first_error_preserved", "missing_policy", nil, []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /other", "other", []string{"account", "files.read"}, okHandler)
				register("GET /files/{id}", "read", []string{"account", "files.read"}, okHandler)
			},
			Policies: map[string]web.RoutePolicy{"read": policy},
		}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux, err := web.Protect(tc.check, tc.routes...)
			if d, ok := configerr.Details(err); mux != nil || !ok || d.Component != "routes" || d.Reason != tc.reason {
				t.Fatalf("registration = %v, want %s", err, tc.reason)
			}
		})
	}
	mux, err := web.Protect(nil, routes("read", "account", "files.read"))
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodHead, "/files/1", nil))
	if w.Code != http.StatusNoContent || w.Header().Get("X-Policy") != "read" {
		t.Fatalf("HEAD got %d %v", w.Code, w.Header())
	}
}

func TestExactOperationSet(t *testing.T) {
	p := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}
	noop := func(http.ResponseWriter, *http.Request) {}
	for _, tc := range []struct {
		name, reason string
		groups       []web.Routes
	}{
		{"zero_routes", "unused_policy", []web.Routes{{
			Register: func(web.RegisterRoute, web.BindingErrorHandler) {},
			Policies: map[string]web.RoutePolicy{"read": p, "write": p},
		}}},
		{"unused_policy", "unused_policy", []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /one", "read", p.Scopes, noop)
			},
			Policies: map[string]web.RoutePolicy{"read": p, "write": p},
		}}},
		{"duplicate_within_group", "duplicate_operation", []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /one", "read", p.Scopes, noop)
				register("GET /two", "read", p.Scopes, noop)
			},
			Policies: map[string]web.RoutePolicy{"read": p, "write": p},
		}}},
		{"unlisted_second_operation", "missing_policy", []web.Routes{{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /one", "read", p.Scopes, noop)
				register("GET /two", "other", p.Scopes, noop)
			},
			Policies: map[string]web.RoutePolicy{"read": p, "write": p},
		}}},
		{"duplicate_across_groups", "duplicate_operation", []web.Routes{
			{
				Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /one", "read", p.Scopes, noop)
				},
				Policies: map[string]web.RoutePolicy{"read": p},
			},
			{
				Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /two", "read", p.Scopes, noop)
				},
				Policies: map[string]web.RoutePolicy{"read": p},
			},
		}},
		{"unused_policy_in_second_group", "unused_policy", []web.Routes{
			{
				Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /one", "read", p.Scopes, noop)
				},
				Policies: map[string]web.RoutePolicy{"read": p},
			},
			{
				Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
					register("GET /two", "write", p.Scopes, noop)
				},
				Policies: map[string]web.RoutePolicy{"write": p, "extra": p},
			},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux, err := web.Protect(nil, tc.groups...)
			if d, ok := configerr.Details(err); mux != nil || !ok || d.Component != "routes" || d.Reason != tc.reason {
				t.Fatalf("registration = %v, want %s", err, tc.reason)
			}
		})
	}
}

func TestProtectDocuments(t *testing.T) {
	document := func(pattern, id string) web.Routes {
		p := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}
		return web.Routes{
			Register: func(add web.RegisterRoute, _ web.BindingErrorHandler) {
				add(pattern, id, p.Scopes, func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("X-Operation", id)
					w.WriteHeader(http.StatusNoContent)
				})
			},
			Policies: map[string]web.RoutePolicy{id: p},
		}
	}
	card := document("GET /cards/{id}", "readCard")
	mux, err := web.Protect(nil, card, document("GET /books/{id}", "readBook"))
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{"/cards/1": "readCard", "/books/1": "readBook"} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, nil))
			if w.Code != http.StatusNoContent || w.Header().Get("X-Operation") != want {
				t.Fatalf("%s %s: %d %v", method, path, w.Code, w.Header())
			}
		}
	}
	for _, pattern := range []string{"GET /cards/{code}", "GET /private-marker/{"} {
		mux, err := web.Protect(nil, card, document(pattern, "findCard"))
		d, ok := configerr.Details(err)
		if mux != nil || !errors.Is(err, configerr.ErrInvalid) || !ok || d.Component != "routes" ||
			d.Reason != "invalid_pattern" || strings.Contains(err.Error(), "private-marker") {
			t.Fatalf("invalid pattern: mux present=%t, diagnostic=%v", mux != nil, d)
		}
	}
	if mux, err := web.ProtectWithReservedPaths(nil, []string{"/shop/hours"}, card, document("GET /private-marker a", "spacePath")); mux != nil ||
		!errors.Is(err, configerr.ErrInvalid) || strings.Contains(err.Error(), "private-marker") {
		t.Fatalf("whitespace pattern with reserved paths: mux present=%t, err=%v", mux != nil, err)
	} else if d, ok := configerr.Details(err); !ok || d.Component != "routes" || d.Reason != "invalid_pattern" {
		t.Fatalf("whitespace pattern diagnostic = %v, want invalid_pattern", d)
	}
	for _, pattern := range []string{
		"GET /shop/hours", "POST /shop/hours", "GET /shop/{id}", "HEAD shop.test/shop/{id}",
		"/shop/{rest...}", "GET /shop/", "GET /shop/hours/", "GET /shop/%68ours",
	} {
		mux, err := web.ProtectWithReservedPaths(nil, []string{"/shop/hours"}, card, document(pattern, "hours"))
		if d, ok := configerr.Details(err); mux != nil || !ok || d.Reason != "reserved_path" {
			t.Fatalf("overlap %q: mux present=%t, diagnostic=%v", pattern, mux != nil, d)
		}
	}
	mux, err = web.ProtectWithReservedPaths(nil, []string{"/shop/hours", "/shop/status"}, card, document("GET /shop/status", "status"))
	if d, ok := configerr.Details(err); mux != nil || !ok || d.Reason != "reserved_path" {
		t.Fatalf("second reserved path overlap: mux present=%t, diagnostic=%v", mux != nil, d)
	}
	mux, err = web.ProtectWithReservedPaths(nil, []string{"", "/shop/hours", "/shop/status"}, card, document("GET /shop/hours/{id}", "staff"))
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/shop/hours/private", nil))
	if w.Code != http.StatusNoContent || w.Header().Get("X-Operation") != "staff" {
		t.Fatal("reserving an exact read displaced a protected descendant")
	}
}

func TestProtectCheckClonesScopesAndPassesBindingError(t *testing.T) {
	contractScopes := []string{"orders.read", "orders.write"}
	var policyCalls int
	var checked []string
	var checkErr error
	p := web.RoutePolicy{
		Scopes: []string{"orders.write", "orders.read"},
		Protect: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				policyCalls++
				next.ServeHTTP(w, r)
			})
		},
	}
	mux, err := web.Protect(func(_ context.Context, required []string) error {
		checked = slices.Clone(required)
		clear(required)
		return checkErr
	}, web.Routes{
		Register: func(register web.RegisterRoute, bindingError web.BindingErrorHandler) {
			register("POST /orders", "create", contractScopes, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("bad") != "" {
					bindingError(w, r, errors.New("bad param"))
					return
				}
				w.WriteHeader(http.StatusCreated)
			})
		},
		Policies: map[string]web.RoutePolicy{"create": p},
	})
	if err != nil {
		t.Fatal(err)
	}
	contractScopes[0] = "tampered"

	checkErr = web.StatusError(http.StatusForbidden)
	denied := httptest.NewRecorder()
	mux.ServeHTTP(denied, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/orders?bad=1", nil))
	if denied.Code != http.StatusForbidden || policyCalls != 0 ||
		!strings.Contains(denied.Header().Get("Content-Type"), "application/problem+json") ||
		!strings.Contains(denied.Body.String(), `"code":"forbidden"`) ||
		!slices.Equal(checked, []string{"orders.read", "orders.write"}) {
		t.Fatalf("denied = %d calls=%d scopes=%v body=%s", denied.Code, policyCalls, checked, denied.Body.String())
	}

	checkErr = nil
	bad := httptest.NewRecorder()
	mux.ServeHTTP(bad, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/orders?bad=1", nil))
	if bad.Code != http.StatusBadRequest || policyCalls != 1 || !strings.Contains(bad.Body.String(), `"code":"invalid_request"`) {
		t.Fatalf("binding error = %d calls=%d body=%s", bad.Code, policyCalls, bad.Body.String())
	}

	ok := httptest.NewRecorder()
	mux.ServeHTTP(ok, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/orders", nil))
	if ok.Code != http.StatusCreated || policyCalls != 2 || !slices.Equal(checked, []string{"orders.read", "orders.write"}) {
		t.Fatalf("allowed = %d calls=%d scopes=%v", ok.Code, policyCalls, checked)
	}
}
