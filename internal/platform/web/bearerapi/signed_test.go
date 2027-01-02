package bearerapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestSignedPostMount(t *testing.T) {
	auth := bearerassembly.Bearer{
		Middleware: func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			})
		},
	}
	signedA := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	signedB := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})
	newProtected := func(t *testing.T, public []web.PublicGET) (bearerassembly.Protected, *int, *int) {
		t.Helper()
		var registerCalls, protectCalls int
		policy := web.RoutePolicy{
			Scopes: []string{"orders"},
			Protect: func(h http.Handler) http.Handler {
				protectCalls++
				return h
			},
		}
		routes := []web.Routes{{
			Register: func(add web.RegisterRoute, _ web.BindingErrorHandler) {
				registerCalls++
				add("GET /orders/{id}", "orders", policy.Scopes, func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusNoContent)
				})
			},
			Policies: map[string]web.RoutePolicy{"orders": policy},
		}}
		protected, err := auth.ProtectRoutes(routes, public)
		if err != nil {
			t.Fatal(err)
		}
		return protected, &registerCalls, &protectCalls
	}

	for _, invalid := range []struct {
		pattern string
		handler http.Handler
		reason  configerr.Reason
	}{
		{"GET /notice", signedA, configerr.Invalid},
		{"POST /notice", nil, configerr.Invalid},
		{"POST /notice", http.HandlerFunc(nil), configerr.Invalid},
		{"POST /", signedA, configerr.Invalid},
		{"POST /notify/caf%C3%A9", signedA, configerr.Invalid},
		{"POST /notify/café", signedA, configerr.Invalid},
		{"POST /notify//event", signedA, configerr.Invalid},
		{"POST /livez", signedA, configerr.Conflict},
		{"POST /readyz", signedA, configerr.Conflict},
	} {
		protected, _, _ := newProtected(t, nil)
		checks := API{SignedPOSTs: []SignedPOST{func(context.Context) (string, http.Handler, error) {
			return invalid.pattern, invalid.handler, nil
		}}}
		err := checks.mountSignedPOSTs(t.Context(), &protected)
		if d, ok := configerr.Details(err); !errors.Is(err, ErrConfig) || !ok || d.Field != "SignedPOSTs" || d.Reason != string(invalid.reason) {
			t.Fatalf("accepted invalid mount %q: err=%v detail=%+v", invalid.pattern, err, d)
		}
	}

	called := false
	nilEntry := API{SignedPOSTs: []SignedPOST{
		func(context.Context) (string, http.Handler, error) {
			called = true
			return "POST /notice", signedA, nil
		},
		nil,
	}}
	protected, _, _ := newProtected(t, nil)
	if err := nilEntry.mountSignedPOSTs(t.Context(), &protected); !errors.Is(err, ErrConfig) || called {
		t.Fatalf("nil SignedPOST entry: err=%v called=%t", err, called)
	}

	duplicate := API{SignedPOSTs: []SignedPOST{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", signedA, nil },
		func(context.Context) (string, http.Handler, error) { return "POST /notice", signedB, nil },
	}}
	protected, _, _ = newProtected(t, nil)
	if err := duplicate.mountSignedPOSTs(t.Context(), &protected); !errors.Is(err, ErrConfig) {
		t.Fatalf("duplicate signed paths accepted: err=%v", err)
	}

	checks := API{SignedPOSTs: []SignedPOST{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", signedA, nil },
		func(context.Context) (string, http.Handler, error) { return "POST /webhook/b", signedB, nil },
	}}
	publicConflict := []web.PublicGET{
		{Path: "/hours", Handler: signedA},
		{Path: "/webhook/b", Handler: signedB},
	}
	protected, _, _ = newProtected(t, publicConflict)
	if err := checks.mountSignedPOSTs(t.Context(), &protected); !errors.Is(err, ErrConfig) {
		t.Fatalf("signed and public paths overlap: err=%v", err)
	}

	routeConflict := API{SignedPOSTs: []SignedPOST{
		func(context.Context) (string, http.Handler, error) { return "POST /orders/9", signedA, nil },
	}}
	protected, regCalls, protCalls := newProtected(t, nil)
	err := routeConflict.mountSignedPOSTs(t.Context(), &protected)
	if d, ok := configerr.Details(err); !ok || d.Component != "routes" || d.Reason != "reserved_path" || *regCalls != 1 || *protCalls != 1 {
		t.Fatalf("route collision: err=%v detail=%+v register=%d protect=%d", err, d, *regCalls, *protCalls)
	}

	protected, regCalls, protCalls = newProtected(t, []web.PublicGET{{Path: "/hours", Handler: func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}}})
	if err := checks.mountSignedPOSTs(t.Context(), &protected); err != nil {
		t.Fatal(err)
	}
	if *regCalls != 1 || *protCalls != 1 {
		t.Fatalf("single-pass route registration violated: register=%d protect=%d", *regCalls, *protCalls)
	}
	handler := protected.Middleware(protected.Mux)
	for _, test := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/hours", 200},
		{"HEAD", "/hours", 401},
		{"POST", "/notice", 202},
		{"POST", "/webhook/b", 201},
		{"GET", "/notice", 405},
		{"GET", "/webhook/b", 405},
		{"POST", "/%6eotice", 401},
		{"POST", "/notice/other", 401},
		{"POST", "//notice", 401},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(test.method, test.path, http.NoBody))
		if w.Code != test.status {
			t.Fatalf("%s %s got %d, want %d", test.method, test.path, w.Code, test.status)
		}
	}
}
