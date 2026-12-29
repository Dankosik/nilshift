package identity_test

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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	identity "example.com/backend/internal/platform/identity/bearer"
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
	middleware, err := identity.Bearer(trust, identity.Profile{ClientID: "web", Audience: audience}, "create")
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
		var input struct {
			Name string `json:"name"`
		}
		if web.Decode(w, r, cfg.MaxBytes, &input) {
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

func TestBearerRejectsInvalidCredentialsBeforeOperation(t *testing.T) {
	issuer := newBearerIssuer(t)
	api := mountBearer(t, issuer.Trust(t), "a")
	valid := issuer.signBearer(t, issuer.claims("a"))
	api.post(t, 200, valid)
	api.post(t, 401)
	api.post(t, 401, valid, valid)
	api.post(t, 401, valid+", "+valid)
	api.post(t, 401, "Bearer")
	api.post(t, 401, valid+" extra")
	api.post(t, 401, "Basic "+strings.TrimPrefix(valid, "Bearer "))
	api.request(t, 401, "POST", "/items", bearerBody, http.Header{"Authorization": {valid}, "Cookie": {"__Host-session=value"}})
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

func TestBearerChecksContractScopesBeforeCustomPolicy(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	auth, err := identity.BearerForRoutes(issuer.Trust(t), profile)
	if err != nil {
		t.Fatal(err)
	}
	noop := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	invalidScopePolicy := web.RoutePolicy{Scopes: []string{"read cancel"}, Protect: func(next http.Handler) http.Handler { return next }}
	err = identity.Protect(http.NewServeMux(), web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /cancel", "cancel", []string{"read cancel"}, noop)
	}, Policies: map[string]web.RoutePolicy{"cancel": invalidScopePolicy}})
	if d, ok := configerr.Details(err); !ok || !errors.Is(err, identity.ErrConfig) || d.Field != "Scope" || d.Reason != string(configerr.Invalid) {
		t.Fatalf("invalid scope = %v, want identity Scope invalid", err)
	}
	emptyScopePolicy := web.RoutePolicy{Scopes: []string{""}, Protect: func(next http.Handler) http.Handler { return next }}
	err = identity.Protect(http.NewServeMux(), web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /cancel", "cancel", []string{""}, noop)
	}, Policies: map[string]web.RoutePolicy{"cancel": emptyScopePolicy}})
	if d, ok := configerr.Details(err); !ok || d.Component != "routes" || d.Reason != "missing_scopes" {
		t.Fatalf("empty scope = %v, want routes missing_scopes", err)
	}
	calls := 0
	p := web.RoutePolicy{Scopes: []string{"read", "cancel"}, Protect: func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; next.ServeHTTP(w, r) })
	}}
	mux := http.NewServeMux()
	err = identity.Protect(mux, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /cancel", "cancel", []string{"cancel", "read"}, noop)
	}, Policies: map[string]web.RoutePolicy{"cancel": p}})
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
	if identity.AccessPolicy(nil, "read").Route().Protect != nil {
		t.Fatal("nil problem handler produced usable route policy")
	}
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "shop", Audience: "orders"}
	auth, err := identity.BearerForRoutes(issuer.Trust(t), profile)
	if err != nil {
		t.Fatal(err)
	}
	policy := identity.AccessPolicy(func(_ context.Context, w http.ResponseWriter, err error) {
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
	auth, err := identity.Bearer(issuer.Trust(t), profile, "read")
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
	auth, err := identity.BearerForRoutes(issuer.Trust(t), profile)
	if err != nil {
		t.Fatal(err)
	}
	policy := identity.AccessPolicy(func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) }, "create")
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
	auth, err := identity.BearerForRoutes(issuer.Trust(t), identity.Profile{ClientID: "web", Audience: "a"})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	required := []string{"read", "create"}
	policy := identity.ActorPolicy(required, func(_ context.Context, caller identity.Access) (string, error) {
		calls++
		return caller.Subject, nil
	}, func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) })
	required[1] = "read"
	mux := http.NewServeMux()
	if err := identity.Protect(mux, web.Routes{Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
		register("POST /items", "create", []string{"read", "create"}, func(w http.ResponseWriter, r *http.Request) {
			if subject, ok := policy.RequireActor(w, r); ok && subject == "private-user" {
				w.WriteHeader(http.StatusCreated)
			}
		})
	}, Policies: map[string]web.RoutePolicy{"create": policy.Route()}}); err != nil {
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
		if mw, err := identity.Bearer(tc.trust, tc.profile, tc.scope); mw != nil || !errors.Is(err, want) {
			t.Fatalf("incomplete bearer configuration = (mw!=nil:%t, %v), want nil middleware and %v", mw != nil, err, want)
		}
	}
}

func (api *bearerAPI) withholdBody(t *testing.T, status int, authorization string) {
	t.Helper()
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
			request := "POST /items HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n" + framing + "\r\nAuthorization: " + authorization + "\r\n\r\n"
			if _, err := io.WriteString(conn, request); err != nil {
				t.Fatal(err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			checkBearerProblem(t, resp, status, "")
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
	api.withholdBody(t, 401, unrecognized)
	limited := issuer.claims("a")
	limited["scope"] = "read recreate"
	api.withholdBody(t, 403, issuer.signBearer(t, limited))
	delete(limited, "scope")
	api.post(t, 403, issuer.signBearer(t, limited))
	issuer.offline()
	issuer.Clock.Add(60)
	api.post(t, 200, valid)
	api.post(t, 503, unrecognized)
	issuer.Clock.Add(60)
	api.withholdBody(t, 503, valid)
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

	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("auth_source_errors_total points = %+v, want 1 source_unavailable", points)
	}
	if reason, ok := points[0].Attributes.Value("access.reason"); !ok || reason.AsString() != "source_unavailable" {
		t.Fatalf("auth_source_errors_total access.reason = (%v, %v), want source_unavailable", reason, ok)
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
			trust := issuer.Trust(t, func(c *identity.Config) { c.Timeout = 200 * time.Millisecond })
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

func TestBearerDiscoveryUnavailableTelemetry(t *testing.T) {
	const outcome = "source_unavailable"
	const providerBody = "private-discovery-response"
	reader := oteltest.RecordMetrics(t)
	recorder := oteltest.RecordSpans(t)
	logs := oteltest.CaptureLogs(t)
	issuer := newBearerIssuer(t)
	var discoveryRequests atomic.Int32
	issuer.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
		discoveryRequests.Add(1)
		http.Error(w, providerBody, http.StatusServiceUnavailable)
	})
	api := mountBearer(t, issuer.Trust(t), "a")

	raw := issuer.Sign(t, issuer.claims("a"))
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items?private-query", strings.NewReader(`{"name":"private-body"}`))
	r.Header.Set("Authorization", "Bearer "+raw)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	api.server.Config.Handler.ServeHTTP(w, r)
	checkBearerProblem(t, w.Result(), http.StatusServiceUnavailable, "dependency_unavailable")
	if discoveryRequests.Load() != 1 || issuer.JWKSRequests.Load() != 0 || api.calls.Load() != 0 {
		t.Fatalf("requests to discovery, JWKS and operation = %d, %d, %d, want 1, 0, 0", discoveryRequests.Load(), issuer.JWKSRequests.Load(), api.calls.Load())
	}

	gotLogs := logs.String()
	if !strings.Contains(gotLogs, `"msg":"bearer authentication"`) || !strings.Contains(gotLogs, `"outcome":"`+outcome+`"`) {
		t.Errorf("missing %s authentication log", outcome)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || len(spans[0].Events()) != 1 {
		t.Fatal("expected one span with one authentication event")
	}
	span := spans[0]
	event := span.Events()[0]
	if event.Name != "bearer authentication" || len(event.Attributes) != 1 ||
		event.Attributes[0].Key != "outcome" || event.Attributes[0].Value.AsString() != outcome {
		t.Errorf("expected span event with outcome %s", outcome)
	}
	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("expected one auth source error with reason %s", outcome)
	}
	if reason, ok := points[0].Attributes.Value("access.reason"); !ok || reason.AsString() != outcome {
		t.Errorf("expected access.reason %s", outcome)
	}
	observed := fmt.Sprint(gotLogs, span.Name(), span.Attributes(), span.Events(), span.Status(), points, w.Header(), w.Body.String())
	if strings.Contains(observed, "private-") || strings.Contains(observed, raw) || strings.Contains(observed, issuer.URL) {
		t.Fatal("discovery outage exposed private data in response or telemetry")
	}
}

func TestRecordAuthSourceErrorIsolatesMeterProviders(t *testing.T) {
	for _, wantReason := range []identity.AuthSourceReason{identity.AuthSourceUnavailable, identity.AuthSourceTimeout} {
		t.Run(string(wantReason), func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			identity.RecordAuthSourceError(t.Context(), "invalid_reason")
			identity.RecordAuthSourceError(t.Context(), wantReason)
			points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
			if len(points) != 1 || points[0].Value != 1 {
				t.Fatalf("points = %+v, want 1 point with value 1", points)
			}
			if got, ok := points[0].Attributes.Value("access.reason"); !ok || got.AsString() != string(wantReason) {
				t.Fatalf("access.reason = (%v, %v), want %s", got, ok, wantReason)
			}
		})
	}
}
