package bearer_test

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
)

type bearerIssuer struct {
	*bearertest.Issuer
}

func newBearerIssuer(t *testing.T) *bearerIssuer {
	t.Helper()
	return &bearerIssuer{Issuer: bearertest.NewIssuer(t)}
}

func (i *bearerIssuer) offline() {
	i.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
}

func (i *bearerIssuer) claims(audience string) map[string]any {
	now := i.Clock.Load()
	return map[string]any{
		"iss": i.URL, "aud": audience, "client_id": "web", "azp": "web",
		"sub": "private-user", "sid": "private-session", "jti": "private-id", "scope": "read create",
		"iat": now - 60, "exp": now + 3600,
	}
}

func (i *bearerIssuer) signBearer(t *testing.T, claims map[string]any) string {
	t.Helper()
	return "Bearer " + i.Sign(t, claims)
}

type bearerAPI struct {
	server   *httptest.Server
	audience string
	calls    atomic.Int32
}

func mountBearer(t *testing.T, trust *identity.Trust, audience string) *bearerAPI {
	t.Helper()
	cfg := service.LocalConfig{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 2000, MaxBytes: 256, MaxConcurrent: 1,
	}
	middleware, err := bearer.Bearer(trust, identity.Profile{ClientID: "web", Audience: audience}, "create")
	if err != nil {
		t.Fatal(err)
	}
	api := &bearerAPI{audience: audience}
	operation := func(w http.ResponseWriter, r *http.Request) {
		api.calls.Add(1)
		caller, ok := identity.Caller(r.Context())
		if !ok || caller.Subject != "private-user" || caller.Issuer != trust.Issuer() || caller.ClientID != "web" || !caller.HasScope("create") {
			t.Error("operation did not receive the verified caller")
		}
		type item struct {
			Name string `json:"name"`
		}
		if input, ok := web.Decode[item](w, r, cfg.MaxBytes); ok {
			_, _ = io.WriteString(w, audience+" "+input.Name)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /items", operation)
	mux.HandleFunc("GET /new", operation)
	mux.HandleFunc("GET /readyz/details", operation)
	mux.HandleFunc("POST /livez", operation)
	server, err := web.New(web.LocalServer(cfg), middleware(mux), web.WithReady(func(ctx context.Context) bool {
		return trust.Ready(ctx) == nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	api.server = httptest.NewTestServer(t, server)
	api.server.Start()
	api.server.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return api
}

func checkBearerProblem(t *testing.T, resp *http.Response, want int, wantCode string) {
	t.Helper()
	defer resp.Body.Close()
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	codes := map[int]string{
		400: "invalid_request", 401: "unauthorized", 403: "forbidden",
		404: "not_found", 405: "method_not_allowed", 503: "dependency_unavailable",
	}
	if wantCode == "" {
		wantCode = codes[want]
	}
	wantTitle := http.StatusText(want)
	if wantCode == "dependency_unavailable" {
		wantTitle = "A dependency is unavailable"
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil || json.Unmarshal(body, &problem) != nil || resp.StatusCode != want || problem.Status != want ||
		problem.Code != wantCode || problem.Title != wantTitle || resp.Header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("got %d %q %q, want problem %d %q %q", resp.StatusCode, problem.Code, problem.Title, want, wantCode, wantTitle)
	}
	challenge := resp.Header.Get("WWW-Authenticate")
	if (challenge == "Bearer" || challenge == `Bearer error="invalid_token"`) != (want == 401) {
		t.Fatalf("unexpected challenge for status %d", want)
	}
	if want == 405 && resp.Header.Get("Allow") != "POST" {
		t.Fatal("router lost the supported method")
	}
}

const bearerBody = `{"name":"example"}`

func (api *bearerAPI) request(t *testing.T, want int, method, path, body string, headers http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, api.server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	maps.Copy(req.Header, headers)
	req.Header.Set("X-User-Id", "spoofed")
	req.Header.Set("Content-Type", "application/json")
	before := api.calls.Load()
	resp, err := api.server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if want >= 400 {
		wantCode := ""
		if want == 503 && path == "/readyz" {
			wantCode = "unavailable"
		}
		checkBearerProblem(t, resp, want, wantCode)
		if want != 400 && api.calls.Load() != before {
			t.Fatal("rejected request reached the operation")
		}
		return
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != want || method == "POST" && string(data) != api.audience+" example" {
		t.Fatalf("unexpected %s response, status %d", path, resp.StatusCode)
	}
}

func (api *bearerAPI) post(t *testing.T, want int, auth ...string) {
	t.Helper()
	api.request(t, want, "POST", "/items", bearerBody, http.Header{"Authorization": auth})
}

func TestRequestBearerPresentation(t *testing.T) {
	if token, status := bearer.RequestBearer(nil); token != "" || status != identity.BearerMissing {
		t.Fatal("nil request presented credentials")
	}
	for _, tc := range []struct {
		name   string
		header http.Header
		token  string
		status identity.BearerStatus
	}{
		{"missing", nil, "", identity.BearerMissing},
		{"session only", http.Header{"Cookie": {"__Host-session=value"}}, "", identity.BearerMissing},
		{"other scheme", http.Header{"Authorization": {"Basic example"}}, "", identity.BearerInvalid},
		{"other scheme with session", http.Header{"Authorization": {"Basic example"}, "Cookie": {"__Host-session=value"}}, "", identity.BearerAmbiguous},
		{"duplicate", http.Header{"Authorization": {"Bearer a", "Bearer a"}}, "", identity.BearerAmbiguous},
		{"combined", http.Header{"Authorization": {"Bearer a, Bearer b"}}, "", identity.BearerAmbiguous},
		{"mixed", http.Header{"Authorization": {"Bearer a"}, "Cookie": {"other=c", "__Host-session=value"}}, "", identity.BearerAmbiguous},
		{"unverified", http.Header{"Authorization": {"bearer  opaque"}, "Cookie": {"other=c"}}, "opaque", identity.BearerValid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", http.NoBody)
			r.Header = tc.header
			if token, status := bearer.RequestBearer(r); status != tc.status || token != tc.token {
				t.Fatalf("got status %d and token present=%t, want %d and present=%t", status, token != "", tc.status, tc.token != "")
			}
		})
	}
}

func TestBearerRejectsInvalidCredentialsBeforeOperation(t *testing.T) {
	issuer := newBearerIssuer(t)
	api := mountBearer(t, issuer.Trust(t), "a")
	valid := issuer.signBearer(t, issuer.claims("a"))
	authorization := "Authorization: " + valid
	api.withholdBody(t, 401, "Bearer")
	api.withholdBody(t, 401, "Bearer", authorization, authorization)
	api.withholdBody(t, 401, "Bearer", authorization, "Cookie: __Host-session=value")
	api.post(t, 401, valid+", "+valid)
	api.post(t, 401, "Bearer")
	api.post(t, 401, valid+" extra")
	api.post(t, 401, "Basic "+strings.TrimPrefix(valid, "Bearer "))
	api.post(t, 200, valid)
	for _, path := range []string{"/new", "/readyz/details", "/%6civez", "/alias/../readyz"} {
		api.request(t, 401, "GET", path, "", nil)
	}
	api.request(t, 401, "POST", "/livez", "", nil)
	api.request(t, 401, "GET", "/missing", "", nil)
	api.request(t, 401, "GET", "/items", "", nil)
	api.request(t, 404, "GET", "/missing", "", http.Header{"Authorization": {valid}})
	api.request(t, 405, "GET", "/items", "", http.Header{"Authorization": {valid}})
	other := newBearerIssuer(t)
	api.post(t, 401, other.signBearer(t, issuer.claims("a")))
	for _, test := range []struct{ header, want string }{
		{"", "Bearer"},
		{"Bearer two tokens", "Bearer"},
		{"Bearer invalid", `Bearer error="invalid_token"`},
		{other.signBearer(t, issuer.claims("a")), `Bearer error="invalid_token"`},
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/new", http.NoBody)
		if test.header != "" {
			r.Header.Set("Authorization", test.header)
		}
		w := httptest.NewRecorder()
		api.server.Config.Handler.ServeHTTP(w, r)
		if w.Code != 401 || w.Header().Get("WWW-Authenticate") != test.want {
			t.Errorf("challenge = %d %q, want 401 %q", w.Code, w.Header().Get("WWW-Authenticate"), test.want)
		}
	}
}

func TestHandlerProtectsWholeMux(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	var calls atomic.Int32
	policy := bearer.ActorPolicy([]string{"create"}, func(_ context.Context, caller identity.Access) (string, error) {
		if caller.Subject != "alice" {
			return "", web.StatusError(http.StatusForbidden)
		}
		return caller.Subject, nil
	}, func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) })
	routes := web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /items", "create", []string{"create"}, func(w http.ResponseWriter, r *http.Request) {
			if actor, ok := policy.RequireActor(w, r); !ok || actor != "alice" {
				t.Error("operation did not receive the authorized actor")
				return
			}
			if _, ok := web.Decode[struct{}](w, r, 128); ok {
				calls.Add(1)
				w.WriteHeader(http.StatusCreated)
			}
		})
	}, Policies: map[string]web.RoutePolicy{"create": policy.Route()}}
	server := httptest.NewTestServer(t, issuer.Handler(t, profile, routes))
	server.StartTLS()
	server.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	token := issuer.AccessToken(t, profile, "alice", "create")
	for _, tc := range []struct {
		method, path, token string
		status              int
	}{
		{"GET", "/missing", "", 401},
		{"GET", "/items", "", 401},
		{"POST", "//items", "", 401},
		{"POST", "/items", "", 401},
		{"POST", "/items", issuer.AccessToken(t, profile, "alice", "read"), 403},
		{"POST", "/items", issuer.AccessToken(t, profile, "bob", "create"), 403},
		{"POST", "/items", token, 400},
		{"GET", "/missing", token, 404},
		{"GET", "/items", token, 405},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, server.URL+tc.path, strings.NewReader("invalid"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		checkBearerProblem(t, resp, tc.status, "")
		var challenge []string
		if tc.status == http.StatusUnauthorized {
			challenge = []string{"Bearer"}
		}
		if resp.Header.Get("Cache-Control") != "no-store" || resp.Header.Get("Location") != "" ||
			!slices.Equal(resp.Header.Values("WWW-Authenticate"), challenge) || calls.Load() != 0 {
			t.Fatalf("%s %s: headers %v, calls %d", tc.method, tc.path, resp.Header, calls.Load())
		}
	}
	q := bearertest.Write{Method: "POST", Target: "/items", JSON: "{}"}
	if w := q.Send(t.Context(), server.Config.Handler, token); w.Code != http.StatusCreated || calls.Load() != 1 {
		t.Fatalf("authorized request: HTTP %d, calls %d", w.Code, calls.Load())
	}
}

func TestHandlerBorrowsTrust(t *testing.T) {
	issuer := newBearerIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	trust := issuer.Trust(t)
	routes := web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("GET /items", "list", []string{"read"}, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
	}, Policies: map[string]web.RoutePolicy{"list": {Scopes: []string{"read"}, Protect: func(h http.Handler) http.Handler { return h }}}}
	if h, err := bearer.Handler(nil, profile, routes); h != nil || !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("missing trust: handler present=%t, err=%v", h != nil, err)
	}
	if h, err := bearer.Handler(trust, identity.Profile{}, routes); h != nil || !errors.Is(err, identity.ErrConfig) {
		t.Fatalf("missing profile: handler present=%t, err=%v", h != nil, err)
	}
	if h, err := bearer.Handler(trust, profile); h != nil || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("missing routes: handler present=%t, err=%v", h != nil, err)
	}
	issuer.offline()
	handler, err := bearer.Handler(trust, profile, routes)
	if err != nil || issuer.JWKSRequests.Load() != 0 {
		t.Fatalf("assembly should leave discovery to the host: %v", err)
	}
	q := bearertest.Write{Method: "GET", Target: "/items"}
	token := issuer.AccessToken(t, profile, "alice", "read")
	checkBearerProblem(t, q.Send(t.Context(), handler, token).Result(), 503, "")
	issuer.SetCertsHandler(nil)
	issuer.Clock.Add(60)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	if w := q.Send(t.Context(), handler, token); w.Code != http.StatusNoContent {
		t.Fatalf("after recovery: HTTP %d", w.Code)
	}
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatalf("request released host trust: %v", err)
	}
	trust.Close()
	checkBearerProblem(t, q.Send(t.Context(), handler, token).Result(), 503, "")
}

func TestBearerChecksContractScopesBeforeCustomPolicy(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	auth, err := bearer.BearerForRoutes(issuer.Trust(t), profile)
	if err != nil {
		t.Fatal(err)
	}
	noop := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	invalidScopePolicy := web.RoutePolicy{Scopes: []string{"read cancel"}, Protect: func(next http.Handler) http.Handler { return next }}
	mux, err := bearer.Protect(web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /cancel", "cancel", []string{"read cancel"}, noop)
	}, Policies: map[string]web.RoutePolicy{"cancel": invalidScopePolicy}})
	if d, ok := configerr.Details(err); mux != nil || !ok || !errors.Is(err, identity.ErrConfig) || d.Field != "Scope" || d.Reason != string(configerr.Invalid) {
		t.Fatalf("invalid scope = %v, want identity Scope invalid", err)
	}
	emptyScopePolicy := web.RoutePolicy{Scopes: []string{""}, Protect: func(next http.Handler) http.Handler { return next }}
	mux, err = bearer.Protect(web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /cancel", "cancel", []string{""}, noop)
	}, Policies: map[string]web.RoutePolicy{"cancel": emptyScopePolicy}})
	if d, ok := configerr.Details(err); mux != nil || !ok || d.Component != "routes" || d.Reason != "missing_scopes" {
		t.Fatalf("empty scope = %v, want routes missing_scopes", err)
	}
	calls := 0
	p := web.RoutePolicy{Scopes: []string{"read", "cancel"}, Protect: func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; next.ServeHTTP(w, r) })
	}}
	cancel := func(id string) web.Routes {
		return web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
			register("POST /cancel", id, []string{"cancel", "read"}, noop)
		}, Policies: map[string]web.RoutePolicy{id: p}}
	}
	mux, err = bearer.Protect(cancel("cancel"), cancel("cancelOrder"))
	if d, ok := configerr.Details(err); mux != nil || !ok || d.Component != "routes" || d.Reason != "invalid_pattern" {
		t.Fatalf("conflicting documents: mux present=%t, diagnostic=%v", mux != nil, d)
	}
	mux, err = bearer.Protect(cancel("cancel"))
	if err != nil {
		t.Fatal(err)
	}
	direct := httptest.NewRecorder()
	mux.ServeHTTP(direct, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/cancel", http.NoBody))
	if direct.Code != http.StatusInternalServerError || calls != 0 || !strings.Contains(direct.Body.String(), `"code":"internal"`) {
		t.Fatalf("missing caller = %d calls=%d body=%s", direct.Code, calls, direct.Body.String())
	}
	for _, tc := range []struct {
		scopes        []string
		status, calls int
	}{
		{[]string{"read"}, 403, 0}, {[]string{"cancel"}, 403, 0}, {[]string{"cancel", "read"}, 204, 1},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/cancel", http.NoBody)
		req.Header.Set("Authorization", "Bearer "+issuer.AccessToken(t, profile, "alice", tc.scopes...))
		w := httptest.NewRecorder()
		auth(mux).ServeHTTP(w, req)
		if w.Code != tc.status || calls != tc.calls {
			t.Fatalf("scopes %v: got %d and %d authorizations", tc.scopes, w.Code, calls)
		}
		if tc.status == http.StatusForbidden && (!strings.Contains(w.Header().Get("Content-Type"), "application/problem+json") || !strings.Contains(w.Body.String(), `"code":"forbidden"`)) {
			t.Fatalf("scopes %v: forbidden response = %s %s", tc.scopes, w.Header().Get("Content-Type"), w.Body.String())
		}
	}
}

func TestAccessPolicyUsesVerifiedCaller(t *testing.T) {
	if bearer.AccessPolicy(nil, "read").Route().Protect != nil {
		t.Fatal("nil problem handler produced usable route policy")
	}
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	auth, err := bearer.BearerForRoutes(issuer.Trust(t), profile)
	if err != nil {
		t.Fatal(err)
	}
	policy := bearer.AccessPolicy(func(_ context.Context, w http.ResponseWriter, err error) {
		w.Header().Set("X-Problem", "custom")
		web.Error(w, err)
	}, "read", "cancel")
	policy.Scopes[0] = "tampered"
	handler := auth(policy.Route().Protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller, ok := policy.RequireActor(w, r)
		if !ok || caller.Subject != "alice" || caller.Issuer != issuer.URL {
			t.Fatal("wrong actor")
		}
		w.WriteHeader(http.StatusNoContent)
	})))
	for _, tc := range []struct {
		scopes []string
		status int
	}{
		{nil, 403}, {[]string{"read"}, 403}, {[]string{"cancel", "tampered"}, 403}, {[]string{"cancel", "read"}, 204},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", http.NoBody)
		req.Header.Set("Authorization", "Bearer "+issuer.AccessToken(t, profile, "alice", tc.scopes...))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("scopes %v: got %d", tc.scopes, w.Code)
		}
		if tc.status == http.StatusForbidden && w.Header().Get("X-Problem") != "custom" {
			t.Fatalf("scopes %v: custom problem handler bypassed", tc.scopes)
		}
	}
}

func TestBearerPreservesOuterRoutePattern(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	auth, err := bearer.Bearer(issuer.Trust(t), profile, "read")
	if err != nil {
		t.Fatal(err)
	}
	inner := http.NewServeMux()
	inner.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	outer := http.NewServeMux()
	outer.Handle("/orders/", auth(inner))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/orders/42", http.NoBody)
	req.Header.Set("Authorization", "Bearer "+issuer.AccessToken(t, profile, "alice", "read"))
	w := httptest.NewRecorder()
	outer.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent || req.Pattern != "/orders/" {
		t.Fatalf("status = %d, outer pattern = %q", w.Code, req.Pattern)
	}
}

func TestMultipartFormReachesServerThroughBearerAndActor(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	auth, err := bearer.BearerForRoutes(issuer.Trust(t), profile)
	if err != nil {
		t.Fatal(err)
	}
	policy := bearer.AccessPolicy(func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) }, "create")
	uploads := http.NewServeMux()
	uploads.HandleFunc("POST /files/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(1024); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := auth(policy.Route().Protect(uploads))
	const body = "--part\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\nabc\r\n--part--\r\n"
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/files/private-id", strings.NewReader(body))
	r.Header.Set("Content-Type", "multipart/form-data; boundary=part")
	r.Header.Set("Authorization", "Bearer "+issuer.AccessToken(t, profile, "alice", "create"))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent || r.MultipartForm == nil || len(r.MultipartForm.File["file"]) != 1 {
		t.Fatalf("server cannot clean up the upload after HTTP %d", w.Code)
	}
	if r.Pattern != "POST /files/{id}" {
		t.Errorf("server observed route %q", r.Pattern)
	}
	if _, ok := identity.Caller(r.Context()); ok {
		t.Error("bearer identity escaped the protected handler")
	}
}

func TestBearerRouteScopesBeforeAuthorization(t *testing.T) {
	issuer := newBearerIssuer(t)
	auth, err := bearer.BearerForRoutes(issuer.Trust(t), identity.Profile{ClientID: "web", Audience: "a"})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	required := []string{"read", "create"}
	policy := bearer.ActorPolicy(required, func(_ context.Context, caller identity.Access) (string, error) {
		calls++
		return caller.Subject, nil
	}, func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) })
	required[1] = "read"
	mux, err := bearer.Protect(web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /items", "create", []string{"read", "create"}, func(w http.ResponseWriter, r *http.Request) {
			if subject, ok := policy.RequireActor(w, r); ok && subject == "private-user" {
				w.WriteHeader(http.StatusCreated)
			}
		})
	}, Policies: map[string]web.RoutePolicy{"create": policy.Route()}})
	if err != nil {
		t.Fatal(err)
	}
	handler := auth(mux)
	for _, tc := range []struct {
		scope         string
		status, calls int
	}{{"read", 403, 0}, {"create", 403, 0}, {"create read", 201, 1}} {
		claims := issuer.claims("a")
		claims["scope"] = tc.scope
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items", http.NoBody)
		r.Header.Set("Authorization", issuer.signBearer(t, claims))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.status || calls != tc.calls {
			t.Errorf("%s: status=%d authorizations=%d", tc.scope, w.Code, calls)
		}
	}
}

func TestBearerRequiresConfiguration(t *testing.T) {
	if _, ok := identity.Caller(t.Context()); ok {
		t.Fatal("missing caller treated as authenticated")
	}
	trust := bearertest.NewIssuer(t).Trust(t)
	profile := identity.Profile{ClientID: "web", Audience: "a"}
	for _, tc := range []struct {
		trust   *identity.Trust
		profile identity.Profile
		scope   string
	}{
		{nil, profile, "read"},
		{&identity.Trust{}, profile, "read"},
		{trust, identity.Profile{ClientID: "web"}, "read"},
		{trust, identity.Profile{Audience: "a"}, "read"},
		{trust, profile, ""},
		{trust, profile, "read create"},
	} {
		want := error(identity.ErrConfig)
		if tc.trust == nil || tc.trust.Issuer() == "" {
			want = configerr.ErrAssembly
		}
		if mw, err := bearer.Bearer(tc.trust, tc.profile, tc.scope); mw != nil || !errors.Is(err, want) {
			t.Fatalf("incomplete bearer configuration = (mw!=nil:%t, %v), want nil middleware and %v", mw != nil, err, want)
		}
	}
}

func (api *bearerAPI) withholdBody(t *testing.T, status int, challenge string, headers ...string) {
	t.Helper()
	var want []string
	if challenge != "" {
		want = []string{challenge}
	}
	for _, framing := range []string{"Content-Length: 2", "Transfer-Encoding: chunked"} {
		t.Run(fmt.Sprintf("%d_%s", status, framing), func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", api.server.Listener.Addr().String(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			before := api.calls.Load()
			request := "POST /items HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n" + strings.Join(append([]string{framing}, headers...), "\r\n") + "\r\n\r\n"
			if _, err := io.WriteString(conn, request); err != nil {
				t.Fatal(err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			checkBearerProblem(t, resp, status, "")
			if got := resp.Header.Values("WWW-Authenticate"); !slices.Equal(got, want) {
				t.Fatalf("got %d challenge fields, want exactly %q", len(got), want)
			}
			if !resp.Close || api.calls.Load() != before {
				t.Fatal("did not reject before body handling and close the connection")
			}
		})
	}
}

func (api *bearerAPI) checkKeepAlive503(t *testing.T, authorization string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", api.server.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	request := "GET /new HTTP/1.1\r\nHost: local\r\nAuthorization: " + authorization + "\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	checkBearerProblem(t, resp, http.StatusServiceUnavailable, "dependency_unavailable")
	if resp.Close {
		t.Fatal("bodyless GET 503 forced Connection: close")
	}
}

func TestBearerTrustFailuresAndRecovery(t *testing.T) {
	issuer := newBearerIssuer(t)
	issuer.offline()
	api := mountBearer(t, issuer.Trust(t), "a")
	valid := issuer.signBearer(t, issuer.claims("a"))
	unrecognized := "Bearer " + issuer.SignWithKID(t, "missing", issuer.claims("a"))
	api.request(t, 200, "GET", "/livez", "", nil)
	api.request(t, 503, "GET", "/readyz", "", nil)
	api.post(t, 503, valid)
	issuer.PublishKeys(issuer.Key.Public)
	issuer.Clock.Add(60)
	api.request(t, 200, "GET", "/readyz", "", nil)
	api.post(t, 200, valid)
	api.post(t, 401, unrecognized)
	api.withholdBody(t, 401, `Bearer error="invalid_token"`, "Authorization: "+unrecognized)
	limited := issuer.claims("a")
	limited["scope"] = "read recreate"
	api.withholdBody(t, 403, "", "Authorization: "+issuer.signBearer(t, limited))
	delete(limited, "scope")
	api.post(t, 403, issuer.signBearer(t, limited))
	issuer.offline()
	issuer.Clock.Add(60)
	api.post(t, 200, valid)
	api.post(t, 503, unrecognized)
	issuer.Clock.Add(60)
	api.withholdBody(t, 503, "", "Authorization: "+valid)
	api.checkKeepAlive503(t, valid)
	api.request(t, 503, "GET", "/readyz", "", nil)
	api.request(t, 200, "GET", "/livez", "", nil)
	issuer.PublishKeys(issuer.Key.Public)
	issuer.Clock.Add(60)
	api.post(t, 200, valid)
	api.request(t, 200, "GET", "/readyz", "", nil)
}

func TestBearerReadinessDuringSlowRefresh(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	issuer := newBearerIssuer(t)
	trust := issuer.Trust(t, func(c *identity.Config) {
		c.Timeout = time.Second
		c.MaxAge = time.Hour
	})
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	api := mountBearer(t, trust, "a")
	api.request(t, 200, "GET", "/readyz", "", nil)

	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	issuer.SetCertsHandler(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
			http.Error(w, "private-jwks-error", http.StatusServiceUnavailable)
		case <-r.Context().Done():
			t.Error("JWKS refresh ended before the probe returned")
		}
	})
	issuer.Clock.Add(61)
	api.request(t, 503, "GET", "/readyz", "", nil)
	pipe, writer := io.Pipe()
	defer pipe.Close()
	defer writer.Close()
	oteltest.SetLogOutput(t, writer)
	unblock()
	probe, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	stop := context.AfterFunc(probe, func() { _ = pipe.Close() })
	defer stop()
	if err := trust.Ready(probe); err != nil {
		t.Fatalf("cached trust waited for the diagnostic sink: %v", err)
	}
	line, err := bufio.NewReader(pipe).ReadString('\n')
	if err != nil || !strings.Contains(line, `"msg":"identity trust refresh","outcome":"source_unavailable"`) ||
		strings.Contains(line, issuer.URL) || strings.Contains(line, "private-jwks-error") {
		t.Fatalf("unexpected refresh telemetry: %s (%v)", line, err)
	}
	logs := oteltest.CaptureLogs(t)
	api.request(t, 200, "GET", "/readyz", "", nil)
	auth := issuer.signBearer(t, issuer.claims("a"))
	api.post(t, 200, auth)
	api.post(t, 200, auth)
	if got := issuer.JWKSRequests.Load(); got != 2 {
		t.Fatalf("JWKS requests = %d, want warmup and one failed refresh", got)
	}
	if strings.Contains(logs.String(), "identity trust refresh") {
		t.Fatal("cached requests repeated the refresh warning")
	}
	if got, ok := oteltest.CollectMetrics(t, reader)["auth_source_errors_total"]; ok {
		t.Fatalf("successful cached access recorded a request source error: %+v", got)
	}
}

func checkBearerLogs(t *testing.T, logs string, span trace.SpanContext, outcome string, status int) {
	t.Helper()
	route := "unmatched"
	if outcome == "accepted" {
		route = "/items"
	}
	var decisions, completions int
	for line := range strings.Lines(logs) {
		var event struct {
			Message string `json:"msg"`
			Trace   string `json:"trace_id"`
			Span    string `json:"span_id"`
			Outcome string `json:"outcome"`
			Route   string `json:"route"`
			Status  int    `json:"status"`
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		switch event.Message {
		case "bearer authentication":
			decisions++
			if event.Outcome != outcome {
				t.Errorf("logged authentication outcome %q, want %q", event.Outcome, outcome)
			}
		case "http request":
			completions++
			if event.Route != route || event.Status != status {
				t.Errorf("%s: logged %s %d, want %s %d", outcome, event.Route, event.Status, route, status)
			}
		default:
			continue
		}
		if event.Trace != span.TraceID().String() || event.Span != span.SpanID().String() {
			t.Errorf("%s: %s did not reference the request span", outcome, event.Message)
		}
	}
	if decisions != 1 || completions != 1 {
		t.Errorf("%s: got %d authentication decisions and %d completions, want one each", outcome, decisions, completions)
	}
}

func TestBearerTelemetry(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	issuer := newBearerIssuer(t)
	trust := issuer.Trust(t)
	api := mountBearer(t, trust, "a")
	recorder := oteltest.RecordSpans(t)
	logs := oteltest.CaptureLogs(t)
	var nilTrust *identity.Trust
	slog.Info("trust_check",
		slog.Any("access", identity.Access{Subject: "private-subject", SID: "private-session"}),
		slog.Any("principal", identity.Principal{Subject: "private-subject", SID: "private-session"}),
		slog.Any("trust", trust),
		slog.Any("nil_trust", nilTrust),
		slog.Any("source", identity.TrustSource{Issuer: issuer.URL, CAFile: "/private/ca.pem"}),
	)
	if !strings.Contains(logs.String(), `"access":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"principal":"[redacted]"`) || strings.Contains(logs.String(), "private-") ||
		!strings.Contains(logs.String(), `"trust":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"nil_trust":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"source":"[redacted]"`) ||
		strings.Contains(logs.String(), "/private/ca.pem") {
		t.Fatalf("unexpected Trust/TrustSource slog redaction: %s", logs.String())
	}
	valid := issuer.signBearer(t, issuer.claims("a"))
	expired, denied := issuer.claims("a"), issuer.claims("a")
	expired["exp"] = issuer.Clock.Load() - 31
	denied["scope"] = "read"
	for _, tc := range []struct {
		outcome string
		auth    []string
	}{
		{"missing", nil},
		{"ambiguous", []string{valid, valid}},
		{"invalid", []string{"Bearer private-token"}},
		{"expired", []string{issuer.signBearer(t, expired)}},
		{"insufficient_scope", []string{issuer.signBearer(t, denied)}},
		{"accepted", []string{valid}},
		{"source_unavailable", []string{valid}},
	} {
		if tc.outcome == "source_unavailable" {
			issuer.offline()
			issuer.Clock.Add(120)
		}
		logs.Reset()
		recorder.Reset()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items?private-query", strings.NewReader(`{"name":"private-body"}`))
		r.Header["Authorization"] = tc.auth
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Cookie", "other=private-cookie")
		w := httptest.NewRecorder()
		api.server.Config.Handler.ServeHTTP(w, r)
		spans := recorder.Ended()
		if len(spans) != 1 || len(spans[0].Events()) != 1 {
			t.Fatalf("missing authentication telemetry for %s", tc.outcome)
		}
		span := spans[0]
		checkBearerLogs(t, logs.String(), span.SpanContext(), tc.outcome, w.Code)
		event := span.Events()[0]
		if event.Name != "bearer authentication" || len(event.Attributes) != 1 || event.Attributes[0].Key != "outcome" || event.Attributes[0].Value.AsString() != tc.outcome {
			t.Fatalf("expected span event for %s", tc.outcome)
		}
		observed := fmt.Sprint(logs.String(), span.Name(), span.Attributes(), span.Events(), span.Status(), w.Header())
		if w.Code >= 400 {
			observed += w.Body.String()
		}
		if strings.Contains(observed, "private-") || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unsafe authentication response or telemetry for %s", tc.outcome)
		}
		for _, header := range tc.auth {
			if strings.Contains(observed, strings.TrimPrefix(header, "Bearer ")) {
				t.Fatalf("credential exposed for %s", tc.outcome)
			}
		}
	}

	identity.RecordAuthSourceError(t.Context(), "invalid_reason")
	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("auth_source_errors_total points = %+v, want 1 source_unavailable", points)
	}
	if reason, ok := points[0].Attributes.Value("access.reason"); !ok || reason.AsString() != "source_unavailable" {
		t.Fatalf("auth_source_errors_total access.reason = (%v, %v), want source_unavailable", reason, ok)
	}

	var discoveryRequests atomic.Int32
	discIssuer := newBearerIssuer(t)
	discIssuer.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
		discoveryRequests.Add(1)
		http.Error(w, "private-discovery-response", http.StatusServiceUnavailable)
	})
	discAPI := mountBearer(t, discIssuer.Trust(t), "a")
	logs.Reset()
	recorder.Reset()
	discReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items?private-query", strings.NewReader(`{"name":"private-body"}`))
	discRaw := discIssuer.Sign(t, discIssuer.claims("a"))
	discReq.Header.Set("Authorization", "Bearer "+discRaw)
	discReq.Header.Set("Content-Type", "application/json")
	discW := httptest.NewRecorder()
	discAPI.server.Config.Handler.ServeHTTP(discW, discReq)
	checkBearerProblem(t, discW.Result(), http.StatusServiceUnavailable, "dependency_unavailable")
	if discoveryRequests.Load() != 1 || discIssuer.JWKSRequests.Load() != 0 || discAPI.calls.Load() != 0 {
		t.Fatalf("discovery outage requests = (%d, %d, %d), want (1, 0, 0)", discoveryRequests.Load(), discIssuer.JWKSRequests.Load(), discAPI.calls.Load())
	}
	discObserved := fmt.Sprint(logs.String(), recorder.Ended(), discW.Header(), discW.Body.String())
	if !strings.Contains(logs.String(), `"outcome":"source_unavailable"`) ||
		strings.Contains(discObserved, "private-") || strings.Contains(discObserved, discRaw) || strings.Contains(discObserved, discIssuer.URL) {
		t.Fatalf("discovery outage telemetry unsafe: %s", discObserved)
	}

	logs.Reset()
	recorder.Reset()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	r := httptest.NewRequestWithContext(canceled, "POST", "/items", strings.NewReader(bearerBody))
	r.Header.Set("Authorization", valid)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	api.server.Config.Handler.ServeHTTP(w, r)
	if w.Code != 499 || strings.Contains(logs.String(), `"msg":"bearer authentication"`) {
		t.Fatalf("canceled request produced status %d and logs %s", w.Code, logs.String())
	}
}

func TestBearerExpiredRequest(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	issuer := newBearerIssuer(t)
	api := mountBearer(t, issuer.Trust(t), "a")
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	r := httptest.NewRequestWithContext(expired, http.MethodPost, "/items", strings.NewReader(bearerBody))
	r.Header.Set("Authorization", issuer.signBearer(t, issuer.claims("a")))
	w := httptest.NewRecorder()
	api.server.Config.Handler.ServeHTTP(w, r)
	checkBearerProblem(t, w.Result(), http.StatusGatewayTimeout, "timeout")
	if api.calls.Load() != 0 {
		t.Fatal("expired request reached operation")
	}
	if _, ok := oteltest.CollectMetrics(t, reader)["auth_source_errors_total"]; ok {
		t.Fatal("expired request reported a source failure")
	}
}

func TestBearerSourceTimeout(t *testing.T) {
	for _, stage := range []string{"discovery", "keys"} {
		t.Run(stage, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			issuer := newBearerIssuer(t)
			stall := func(w http.ResponseWriter, r *http.Request) {
				_ = http.NewResponseController(w).Flush()
				<-r.Context().Done()
			}
			if stage == "discovery" {
				issuer.SetDiscoveryHandler(stall)
			} else {
				issuer.SetCertsHandler(stall)
			}
			trust := issuer.Trust(t, func(c *identity.Config) { c.Timeout = 100 * time.Millisecond })
			api := mountBearer(t, trust, "a")
			valid := issuer.signBearer(t, issuer.claims("a"))
			api.post(t, 503, valid)
			api.post(t, 503, valid)
			points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
			if len(points) != 1 || points[0].Value != 2 {
				t.Fatalf("source errors = %+v, want two timeouts", points)
			}
			if reason, ok := points[0].Attributes.Value("access.reason"); !ok || reason.AsString() != "source_timeout" {
				t.Errorf("timeout reason = %v, want source_timeout", reason)
			}
			issuer.SetDiscoveryHandler(nil)
			issuer.SetCertsHandler(nil)
			issuer.Clock.Add(60)
			api.post(t, 200, valid)
		})
	}
}
