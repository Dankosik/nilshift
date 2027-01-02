package bearerassembly_test

import (
	"context"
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
		protected, err := auth.Protect(routes, invalid)
		if protected.Mux != nil || protected.Middleware != nil || !errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("public GETs %+v: mux=%t middleware=%t err=%v", invalid, protected.Mux != nil, protected.Middleware != nil, err)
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
		protected, err := auth.Protect(routes, tc.public)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, nil)
		w := httptest.NewRecorder()
		protected.Middleware(protected.Mux).ServeHTTP(w, req)
		if w.Code != tc.want || req.Pattern != tc.wantPattern {
			t.Fatalf("%s %s: got %d pattern=%q, want %d pattern=%q", tc.method, tc.target, w.Code, req.Pattern, tc.want, tc.wantPattern)
		}
	}
}

func TestMissingHandler(t *testing.T) {
	if !web.MissingHandler(nil) {
		t.Fatal("MissingHandler(nil) = false, want true")
	}
	if !web.MissingHandler(http.HandlerFunc(nil)) {
		t.Fatal("MissingHandler(http.HandlerFunc(nil)) = false, want true")
	}
	if web.MissingHandler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})) {
		t.Fatal("MissingHandler(non-nil HandlerFunc) = true, want false")
	}
	if web.MissingHandler(http.NotFoundHandler()) {
		t.Fatal("MissingHandler(NotFoundHandler) = true, want false")
	}
}

func TestProtectAndMountPOSTs(t *testing.T) {
	errTest := configerr.New("api")
	fail := func(r configerr.Reason) error { return errTest.Field("SignedPOSTs", r) }
	type builder = func(context.Context) (string, http.Handler, error)
	postOK := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	getOK := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }

	if _, err := (bearerassembly.Bearer{}).Protect(nil, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("zero Bearer.Protect = %v, want ErrAssembly", err)
	}
	var zeroProtected bearerassembly.Protected
	for _, err := range []error{
		bearerassembly.MountPOSTs[builder](t.Context(), nil, nil, fail),
		bearerassembly.MountPOSTs[builder](t.Context(), &zeroProtected, nil, fail),
	} {
		if !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("uninitialized Protected MountPOSTs = %v, want ErrAssembly", err)
		}
	}

	var registerCalls, protectCalls int
	policy := web.RoutePolicy{
		Scopes: []string{"read"},
		Protect: func(h http.Handler) http.Handler {
			protectCalls++
			return h
		},
	}
	routes := []web.Routes{{
		Register: func(add web.RegisterRoute, _ web.BindingErrorHandler) {
			registerCalls++
			add("GET /a/{x}", "getA", policy.Scopes, func(http.ResponseWriter, *http.Request) {})
			add("DELETE /{y}/b", "deleteB", policy.Scopes, func(http.ResponseWriter, *http.Request) {})
			add("GET /orders/{id}", "getOrder", policy.Scopes, func(http.ResponseWriter, *http.Request) {})
			add("POST /orders/{id}", "postOrder", policy.Scopes, func(http.ResponseWriter, *http.Request) {})
			add("/shared/item/{id}", "shared", policy.Scopes, func(http.ResponseWriter, *http.Request) {})
		},
		Policies: map[string]web.RoutePolicy{
			"getA":      policy,
			"deleteB":   policy,
			"getOrder":  policy,
			"postOrder": policy,
			"shared":    policy,
		},
	}}
	auth := bearerassembly.Bearer{
		Middleware: func(http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			})
		},
	}
	protected, err := auth.Protect(routes, []web.PublicGET{{Path: "/hours", Handler: getOK}})
	if err != nil {
		t.Fatal(err)
	}
	if err := bearerassembly.MountPOSTs[builder](t.Context(), &protected, nil, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil fail callback = %v, want ErrAssembly", err)
	}

	firstCalled := false
	err = bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
		func(context.Context) (string, http.Handler, error) {
			firstCalled = true
			return "POST /notice", postOK, nil
		},
		nil,
	}, fail)
	if !errors.Is(err, errTest) || firstCalled {
		t.Fatalf("nil builder entry: err=%v firstCalled=%t", err, firstCalled)
	}

	if err := bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", postOK, nil },
		func(context.Context) (string, http.Handler, error) { return "POST /notice", postOK, nil },
	}, fail); !errors.Is(err, errTest) {
		t.Fatalf("within-batch duplicate POST = %v, want conflict", err)
	}

	secondCalled := false
	err = bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
		func(context.Context) (string, http.Handler, error) { return "GET /bad", postOK, nil },
		func(context.Context) (string, http.Handler, error) {
			secondCalled = true
			return "POST /good", postOK, nil
		},
	}, fail)
	if d, ok := configerr.Details(err); !ok || d.Component != "api" || d.Field != "SignedPOSTs" || d.Reason != "invalid" || secondCalled {
		t.Fatalf("fail-fast invalid POST: err=%v detail=%+v secondCalled=%t", err, d, secondCalled)
	}

	boom := errors.New("builder boom")
	if err := bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
		func(context.Context) (string, http.Handler, error) { return "", nil, boom },
	}, fail); !errors.Is(err, boom) {
		t.Fatalf("builder error = %v, want %v", err, boom)
	}

	for _, colliding := range []string{"POST /a/1", "POST /1/b", "POST /orders/9", "POST /shared/item/9"} {
		err := bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
			func(context.Context) (string, http.Handler, error) { return "POST /notice", postOK, nil },
			func(context.Context) (string, http.Handler, error) { return colliding, postOK, nil },
		}, fail)
		if d, ok := configerr.Details(err); !ok || d.Component != "routes" || d.Reason != "reserved_path" {
			t.Fatalf("colliding %q: err=%v detail=%+v", colliding, err, d)
		}
	}

	if err := bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", postOK, nil },
	}, fail); err != nil {
		t.Fatalf("valid MountPOSTs after failed attempt = %v", err)
	}
	if err := bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", postOK, nil },
	}, fail); !errors.Is(err, errTest) {
		t.Fatalf("duplicate across MountPOSTs calls = %v, want conflict", err)
	}
	if err := bearerassembly.MountPOSTs(t.Context(), &protected, []builder{
		func(context.Context) (string, http.Handler, error) { return "POST /hours", postOK, nil },
	}, fail); !errors.Is(err, errTest) {
		t.Fatalf("MountPOSTs overlapping prior PublicGET = %v, want conflict", err)
	}
	if registerCalls != 1 || protectCalls != 5 {
		t.Fatalf("single-pass violated: registerCalls=%d protectCalls=%d, want 1 and 5", registerCalls, protectCalls)
	}

	noPublic, err := auth.Protect(routes, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := bearerassembly.MountPOSTs(t.Context(), &noPublic, []builder{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", postOK, nil },
	}, fail); err != nil {
		t.Fatalf("MountPOSTs without PublicGETs = %v", err)
	}
	if err := bearerassembly.MountPOSTs(t.Context(), &noPublic, []builder{
		func(context.Context) (string, http.Handler, error) { return "POST /notice", postOK, nil },
	}, fail); !errors.Is(err, errTest) {
		t.Fatalf("duplicate MountPOSTs without PublicGETs = %v, want conflict", err)
	}

	handler := protected.Middleware(protected.Mux)
	for _, tc := range []struct {
		method, target string
		want           int
		wantAllow      string
	}{
		{"GET", "/hours", 204, ""},
		{"HEAD", "/hours", 401, ""},
		{"POST", "/notice", 202, ""},
		{"GET", "/notice", 405, "POST"},
		{"POST", "/%6eotice", 401, ""},
	} {
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, http.NoBody)
		handler.ServeHTTP(w, req)
		if w.Code != tc.want || w.Header().Get("Allow") != tc.wantAllow {
			t.Fatalf("%s %s = %d Allow=%q, want %d Allow=%q", tc.method, tc.target, w.Code, w.Header().Get("Allow"), tc.want, tc.wantAllow)
		}
	}
}
