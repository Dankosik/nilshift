package bearerassembly_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/internal/bearerassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func TestAttachedTrustClosesWithScope(t *testing.T) {
	t.Parallel()
	issuer := bearertest.NewIssuer(t)
	cfg := identity.BearerConfig{
		TrustSource: issuer.TrustSource(t),
		ClientID:    "web",
		Audience:    "orders",
	}
	var auth bearerassembly.Bearer
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		auth, err = bearerassembly.Attach(life, cfg, "orders.access")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(auth.Trust.Close)
	if !auth.Ready(t.Context()) {
		t.Fatal("attached trust is not ready")
	}
	handler := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, tc := range []struct {
		scopes []string
		want   int
	}{
		{[]string{"orders.read"}, http.StatusForbidden},
		{[]string{"orders.read", "orders.access"}, http.StatusNoContent},
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/orders", http.NoBody)
		r.Header.Set("Authorization", "Bearer "+issuer.AccessToken(t, cfg.Profile, "alice", tc.scopes...))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("scopes %v returned %d, want %d", tc.scopes, w.Code, tc.want)
		}
	}
	if err := resources.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := auth.Trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("trust after scope close: %v", err)
	}
	if auth.Ready(t.Context()) {
		t.Fatal("closed trust is still ready")
	}
}

func TestPublicGETRegistration(t *testing.T) {
	t.Parallel()
	issuer := bearertest.NewIssuer(t)
	var auth bearerassembly.Bearer
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		auth, err = bearerassembly.Attach(life, identity.BearerConfig{
			TrustSource: issuer.TrustSource(t), ClientID: "web", Audience: "shop",
		}, "")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resources.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	policy := web.RoutePolicy{Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}
	routes := []web.Routes{{
		Register: func(add web.RegisterRoute, _ web.BindingErrorHandler) {
			add("GET /orders/{id}", "order", policy.Scopes, func(http.ResponseWriter, *http.Request) {
				t.Fatal("public branch entered the protected operation")
			})
		},
		Policies: map[string]web.RoutePolicy{"order": policy},
	}}
	hours := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	status := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	for _, invalid := range [][]web.PublicGET{
		{{}},
		{{Path: "/hours"}},
		{{Handler: hours}},
		{{Path: "/", Handler: hours}},
		{{Path: "hours", Handler: hours}},
		{{Path: "/hours/", Handler: hours}},
		{{Path: "/%68ours", Handler: hours}},
		{{Path: "/{id}", Handler: hours}},
		{{Path: "/readyz", Handler: hours}},
		{{Path: "/livez", Handler: hours}},
		{{Path: "/orders/9", Handler: hours}},
		{{Path: "/hours", Handler: hours}, {Path: "/hours", Handler: status}},
		{{Path: "/hours", Handler: hours}, {Path: "/orders/9", Handler: status}},
		{{Path: "/hours", Handler: hours}, {Path: "/livez", Handler: status}},
	} {
		mux, middleware, err := auth.Protect(routes, invalid)
		if mux != nil || middleware != nil || !errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("public GETs %+v: mux=%t middleware=%t err=%v", invalid, mux != nil, middleware != nil, err)
		}
	}
	multiple := []web.PublicGET{
		{Path: "/hours", Handler: hours},
		{Path: "/status", Handler: status},
	}
	for _, tc := range []struct {
		public         []web.PublicGET
		method, target string
		want           int
		wantPattern    string
	}{
		{nil, "GET", "/hours", 401, ""},
		{multiple, "GET", "/hours", 204, "GET /hours"},
		{multiple, "GET", "/status", 200, "GET /status"},
		{multiple, "HEAD", "/hours", 401, ""},
		{multiple, "GET", "/%68ours", 401, ""},
		{multiple, "GET", "/orders/9", 401, ""},
	} {
		mux, middleware, err := auth.Protect(routes, tc.public)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, nil)
		w := httptest.NewRecorder()
		middleware(mux).ServeHTTP(w, req)
		if w.Code != tc.want || req.Pattern != tc.wantPattern {
			t.Fatalf("%s %s: got %d pattern=%q, want %d pattern=%q", tc.method, tc.target, w.Code, req.Pattern, tc.want, tc.wantPattern)
		}
	}
}
