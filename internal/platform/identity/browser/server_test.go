package browser_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/web"
)

func TestClosedByDefault(t *testing.T) {
	trust := bearertest.NewTrustServer(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("unexpected request to issuer before authentication")
		w.WriteHeader(http.StatusBadRequest)
	}, func(c *identity.Config) {
		c.MaxAge = time.Minute
		c.RefreshInterval = time.Second
	})
	pool := postgrestest.UnreachablePool(t)
	accounts := browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
		t.Fatal("account lookup before authentication")
		return uuid.Nil(), nil
	}}
	cookieKey := bytes.Repeat([]byte{0x42}, 32)
	cfg := browser.Config{
		Origin: "https://accounts.example", ClientID: "accounts", Audience: "api",
		ClientSecret: "test-secret", Scope: "read",
		CookieKey:  cookieKey,
		AttemptTTL: time.Minute, IdleTTL: time.Hour, AbsoluteTTL: time.Hour, TokenTimeout: time.Second,
	}
	for _, invalid := range []func(*browser.Config){
		func(c *browser.Config) { c.Scope = "" },
		func(c *browser.Config) { c.Scope = "offline_access" },
		func(c *browser.Config) { c.Scope = "openid" },
		func(c *browser.Config) { c.Origin = "http://accounts.example" },
		func(c *browser.Config) { c.Origin = "https://APP.EXAMPLE.TEST" },
		func(c *browser.Config) { c.Origin = "https://app.example.test:443" },
		func(c *browser.Config) { c.Origin = "https://bad_host" },
		func(c *browser.Config) { c.CookieKey = nil; c.PreviousCookieKeys = nil },
	} {
		bad := cfg
		invalid(&bad)
		if _, err := browser.New(bad, trust, pool, accounts); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("accepted or misclassified invalid configuration %+v: got %v, want identity.ErrConfig", bad, err)
		}
	}
	for _, tc := range []struct {
		field string
		edit  func(*browser.Config)
	}{
		{"ClientID", func(c *browser.Config) { c.ClientID = "" }},
		{"Origin", func(c *browser.Config) { c.Origin = "https://accounts.example/callback" }},
		{"ClientSecret", func(c *browser.Config) { c.ClientSecret = "" }},
		{"CookieKey", func(c *browser.Config) { c.CookieKey = []byte{1} }},
		{"PreviousCookieKeys", func(c *browser.Config) { c.PreviousCookieKeys = [][]byte{{1}} }},
		{"AttemptTTL", func(c *browser.Config) { c.AttemptTTL = 0 }},
		{"IdleTTL", func(c *browser.Config) { c.IdleTTL = 0 }},
		{"AbsoluteTTL >= IdleTTL", func(c *browser.Config) { c.AbsoluteTTL = time.Second }},
		{"TokenTimeout", func(c *browser.Config) { c.TokenTimeout = -time.Second }},
	} {
		t.Run("config/"+tc.field, func(t *testing.T) {
			bad := cfg
			tc.edit(&bad)
			if _, err := browser.New(bad, trust, pool, accounts); !errors.Is(err, identity.ErrConfig) ||
				!strings.Contains(err.Error(), tc.field) || strings.Contains(err.Error(), cfg.ClientSecret) {
				t.Fatalf("New error = %v, want identity.ErrConfig naming %s with redacted values", err, tc.field)
			}
		})
	}
	t.Run("config/Audience", func(t *testing.T) {
		bad := cfg
		bad.Audience = ""
		auth, err := browser.New(bad, trust, pool, accounts)
		want := configerr.Detail{Component: "identity", Field: "Audience", Reason: string(configerr.Invalid)}
		if detail, ok := configerr.Details(err); auth != nil || !errors.Is(err, identity.ErrConfig) || !ok || detail != want {
			t.Fatalf("New with missing Audience = (%v, %v, %+v), want nil and %+v", auth, err, detail, want)
		}
	})
	for _, tc := range []struct {
		name        string
		trust       *identity.Trust
		pool        *pgxpool.Pool
		accounts    browser.Accounts
		requirement string
	}{
		{"nil_trust", nil, pool, accounts, "requires trust"},
		{"missing_dependencies", nil, nil, browser.Accounts{}, "requires trust"},
		{"zero_trust", &identity.Trust{}, pool, accounts, "requires trust"},
		{"nil_pool", trust, nil, accounts, "requires a PostgreSQL pool"},
		{"nil_lookup", trust, pool, browser.Accounts{}, "requires an account resolver"},
	} {
		t.Run("dependencies/"+tc.name, func(t *testing.T) {
			_, err := browser.New(cfg, tc.trust, tc.pool, tc.accounts)
			if !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) || !strings.Contains(err.Error(), tc.requirement) {
				t.Fatalf("New = %v, want assembly error naming requirement %q", err, tc.requirement)
			}
		})
	}
	for _, validOrigin := range []string{
		"https://app.example.test",
		"https://app.example.test:8443",
		"https://[::1]:8443",
	} {
		okCfg := cfg
		okCfg.Origin = validOrigin
		if _, err := browser.New(okCfg, trust, pool, accounts); err != nil {
			t.Errorf("rejected valid origin %q: %v", validOrigin, err)
		}
	}
	oidcOnly := cfg
	oidcOnly.Audience, oidcOnly.Scope, oidcOnly.TokenTimeout = "", "", 0
	if _, err := browser.New(oidcOnly, trust, pool, accounts); err != nil {
		t.Errorf("rejected OIDC-only config with default TokenTimeout: %v", err)
	}
	oidcOnly.CookieKey, oidcOnly.PreviousCookieKeys = nil, [][]byte{cookieKey}
	if _, err := browser.New(oidcOnly, trust, pool, accounts); !errors.Is(err, identity.ErrConfig) {
		t.Errorf("previous keys without an active cookie key: got %v, want identity.ErrConfig", err)
	}

	auth, err := browser.New(cfg, trust, pool, accounts)
	if err != nil {
		t.Fatal(err)
	}
	checkInterruptedRequests(t, auth, cfg.Origin)
	checkRedaction(t, auth, cfg)
	checkRoutes(t, auth)
	if id, ok := browser.AccountID(t.Context()); ok || id != uuid.Nil() {
		t.Fatalf("empty context AccountID = (%v, %v), want (nil, false)", id, ok)
	}
}

func checkInterruptedRequests(t *testing.T, auth *browser.Server, origin string) {
	t.Helper()
	t.Run("direct_handler_interrupted", func(t *testing.T) {
		deadline, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer stop()
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		for _, tc := range []struct {
			name, method, path, body string
			ctx                      context.Context
			want                     int
			code                     string
		}{
			{"session_deadline", http.MethodGet, "/auth/session", "", deadline, http.StatusServiceUnavailable, "dependency_unavailable"},
			{"session_canceled", http.MethodGet, "/auth/session", "", canceled, 499, "request_canceled"},
			{"unread_post_canceled", http.MethodPost, "/mutate", "unread", canceled, 499, "request_canceled"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var logBuf bytes.Buffer
				prev := slog.Default()
				slog.SetDefault(correlation.NewLogger(&logBuf))
				t.Cleanup(func() { slog.SetDefault(prev) })
				r := httptest.NewRequestWithContext(tc.ctx, tc.method, tc.path, strings.NewReader(tc.body))
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "session"})
				r.Header.Set("Origin", origin)
				w := httptest.NewRecorder()
				auth.Handler(nil).ServeHTTP(w, r)
				if w.Code != tc.want || w.Header().Get("Content-Type") != "application/problem+json" ||
					!bytes.Contains(w.Body.Bytes(), []byte(`"code":"`+tc.code+`"`)) {
					t.Errorf("interrupted session check returned %d, want problem %d", w.Code, tc.want)
				}
				if tc.body != "" && w.Header().Get("Connection") != "close" {
					t.Error("canceled request left the unread body on the connection")
				}
				if tc.want == 499 && strings.Contains(logBuf.String(), `"outcome":"unavailable"`) {
					t.Errorf("canceled request logged unavailable: %s", logBuf.String())
				}
			})
		}
	})
}

func checkRedaction(t *testing.T, auth *browser.Server, cfg browser.Config) {
	t.Helper()
	wantBasic := base64.StdEncoding.EncodeToString([]byte(url.QueryEscape(cfg.ClientID) + ":" + url.QueryEscape(cfg.ClientSecret)))
	formatted := fmt.Sprintf("%v %+v %#v %v %+v %#v", auth, auth, auth, *auth, *auth, *auth)
	if strings.Contains(fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), cfg.ClientSecret) {
		t.Fatal("browser config leaked secret in formatting")
	}
	if raw, err := cfg.MarshalText(); err == nil || len(raw) != 0 {
		t.Fatalf("browser.Config.MarshalText() = (%q, %v), want error and empty output", raw, err)
	}
	if raw, err := json.Marshal(cfg); err == nil || bytes.Contains(raw, []byte(cfg.ClientSecret)) {
		t.Fatalf("json.Marshal(browser.Config) = (%q, %v), want error without secret", raw, err)
	}
	for _, sensitive := range []string{cfg.ClientSecret, wantBasic} {
		if strings.Contains(formatted, sensitive) {
			t.Fatalf("Server formatting exposed sensitive credential %q: %s", sensitive, formatted)
		}
	}
	wantFormatted := "[redacted] [redacted] browser.Server{[redacted]} [redacted] [redacted] browser.Server{[redacted]}"
	if formatted != wantFormatted {
		t.Fatalf("Server formatting = %q, want %q", formatted, wantFormatted)
	}
	var logBuf bytes.Buffer
	var nilServer *browser.Server
	correlation.NewLogger(&logBuf).Info("browser_redaction",
		slog.Any("account", browser.Identity{Issuer: "https://issuer.example", Subject: "private-subject"}),
		slog.Any("server", auth),
		slog.Any("nil_server", nilServer),
		slog.Any("config", cfg),
	)
	if !strings.Contains(logBuf.String(), `"account":"[redacted]"`) ||
		!strings.Contains(logBuf.String(), `"server":"[redacted]"`) ||
		!strings.Contains(logBuf.String(), `"nil_server":"[redacted]"`) ||
		!strings.Contains(logBuf.String(), `"config":"[redacted]"`) ||
		strings.Contains(logBuf.String(), "private-subject") ||
		strings.Contains(logBuf.String(), "issuer.example") ||
		strings.Contains(logBuf.String(), cfg.ClientSecret) ||
		strings.Contains(logBuf.String(), wantBasic) {
		t.Fatalf("browser slog redaction failed: %s", logBuf.String())
	}
}

func checkRoutes(t *testing.T, auth *browser.Server) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /new", func(http.ResponseWriter, *http.Request) { t.Fatal("unprotected route") })
	mux.HandleFunc("POST /mutate", func(http.ResponseWriter, *http.Request) {
		t.Fatal("mutating route bypassed CSRF/origin check")
	})
	h, err := web.New(web.LocalServer(service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 4096}), auth.Handler(mux))
	if err != nil {
		t.Fatal(err)
	}
	for endpoint, want := range map[string]int{"/new": 401, "/auth/session": 401, "/auth/callback": 400, "/auth/login?return=https://other.example": 400, "/livez": 200, "/readyz": 200} {
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, http.NoBody)
		r.Header.Set("X-User", "admin")
		h.ServeHTTP(w, r)
		if w.Code != want || w.Header().Get("Location") != "" {
			t.Errorf("%s returned %d, want %d", endpoint, w.Code, want)
		}
	}

	const (
		origin  = "https://accounts.example"
		session = "__Host-session=sess-1"
	)
	for _, tc := range []struct {
		name, method, target string
		header               http.Header
		want                 int
	}{
		{"head_does_not_start_login", http.MethodHead, origin + "/auth/login", nil, http.StatusUnauthorized},
		{"callback_wrong_host", http.MethodGet, "https://evil.example/auth/callback", nil, http.StatusBadRequest},
		{"signed_out_wrong_host", http.MethodGet, "https://evil.example/auth/signed-out", nil, http.StatusBadRequest},
		{"login_path_traversal", http.MethodGet, origin + "/a/../auth/login", nil, http.StatusBadRequest},
		{"login_percent_encoded_bypass", http.MethodGet, origin + "/%61uth/login", nil, http.StatusBadRequest},
		{"login_bare_query", http.MethodGet, origin + "/auth/login?", nil, http.StatusBadRequest},
		{"login_duplicate_authorization_cookie", http.MethodGet, origin + "/auth/login", http.Header{
			"Cookie": {"__Host-authorization=first", "__Host-authorization=second"},
		}, http.StatusBadRequest},
		{"ambiguous_cookie_and_bearer", http.MethodGet, origin + "/new", http.Header{
			"Cookie": {session}, "Authorization": {"Bearer tok"},
		}, http.StatusUnauthorized},
		{"malformed_cookie_header_on_protected", http.MethodGet, origin + "/new", http.Header{
			"Cookie": {session + "; malformed"},
		}, http.StatusUnauthorized},
		{"duplicate_session_cookie", http.MethodGet, origin + "/new", http.Header{
			"Cookie": {session + "; __Host-session=sess-2"},
		}, http.StatusUnauthorized},
		{"post_missing_origin_and_fetch_site", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session},
		}, http.StatusForbidden},
		{"post_cross_origin", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {"https://evil.example"},
		}, http.StatusForbidden},
		{"post_http_origin_downgrade", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {"http://accounts.example"},
		}, http.StatusForbidden},
		{"post_cross_site_fetch_header", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {origin}, "Sec-Fetch-Site": {"cross-site"},
		}, http.StatusForbidden},
		{"post_same_site_subdomain", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Sec-Fetch-Site": {"same-site"},
		}, http.StatusForbidden},
		{"post_duplicate_origin", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {origin, origin},
		}, http.StatusForbidden},
		{"post_null_origin", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {"null"},
		}, http.StatusForbidden},
		{"post_duplicate_fetch_site", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {origin}, "Sec-Fetch-Site": {"same-origin", "same-origin"},
		}, http.StatusForbidden},
		{"post_none_fetch_site_foreign_origin", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {"https://evil.example"}, "Sec-Fetch-Site": {"none"},
		}, http.StatusForbidden},
		{"put_missing_origin_and_fetch_site", http.MethodPut, origin + "/mutate", http.Header{
			"Cookie": {session},
		}, http.StatusForbidden},
		{"delete_cross_origin", http.MethodDelete, origin + "/mutate", http.Header{
			"Cookie": {session}, "Origin": {"https://evil.example"},
		}, http.StatusForbidden},
		{"logout_missing_origin_and_fetch_site", http.MethodPost, origin + "/auth/logout", nil, http.StatusForbidden},
		{"logout_empty_session_cookie", http.MethodPost, origin + "/auth/logout", http.Header{
			"Cookie": {"__Host-session="}, "Origin": {origin},
		}, http.StatusUnauthorized},
		{"logout_sso_cross_site", http.MethodPost, origin + "/auth/logout/sso", http.Header{
			"Origin": {origin}, "Sec-Fetch-Site": {"cross-site"},
		}, http.StatusForbidden},
		{"post_same_origin_fetch_site_passes_csrf", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Sec-Fetch-Site": {"same-origin"},
		}, http.StatusServiceUnavailable},
		{"post_none_fetch_site_passes_csrf", http.MethodPost, origin + "/mutate", http.Header{
			"Cookie": {session}, "Sec-Fetch-Site": {"none"},
		}, http.StatusServiceUnavailable},
	} {
		t.Run("routes/"+tc.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, http.NoBody)
			maps.Copy(r.Header, tc.header)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("%s got HTTP %d, want %d", tc.name, w.Code, tc.want)
			}
			if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Referrer-Policy") != "no-referrer" {
				t.Fatalf("%s missing security headers: %v", tc.name, w.Header())
			}
		})
	}
	t.Run("routes/backchannel_bare_query", func(t *testing.T) {
		const payload = "logout_token=tok"
		body := strings.NewReader(payload)
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/auth/backchannel-logout?", body)
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest || body.Len() != len(payload) {
			t.Fatalf("backchannel with bare query returned %d after reading %d bytes, want 400 without reading body", w.Code, len(payload)-body.Len())
		}
	})
	t.Run("routes/backchannel_nil_body", func(t *testing.T) {
		r := &http.Request{
			Method: http.MethodPost,
			URL:    &url.URL{Scheme: "https", Host: "accounts.example", Path: "/auth/backchannel-logout"},
			Host:   "accounts.example",
			Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}},
		}
		w := httptest.NewRecorder()
		auth.Handler(nil).ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("backchannel with nil body returned %d, want 400", w.Code)
		}
	})
}

func TestZeroBrowserServerFailsClosed(t *testing.T) {
	preview, err := browser.RunSessionCleanup(t.Context(), nil, "preview", time.Second)
	if !errors.Is(err, identity.ErrUnavailable) || preview.Outcome != "error" || preview.EligibleCount != nil {
		t.Fatalf("preview without a pool = %+v, %v", preview, err)
	}
	if _, err := browser.RunSessionCleanup(t.Context(), nil, "execute", time.Second); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("cleanup without a pool = %v, want ErrUnavailable", err)
	}
	pool := postgrestest.UnreachablePool(t)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := browser.RunSessionCleanup(canceled, nil, "execute", time.Second); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("canceled cleanup without a pool = %v, want ErrUnavailable", err)
	}
	result, err := browser.RunSessionCleanup(canceled, pool, "execute", time.Second)
	if !errors.Is(err, context.Canceled) || result.Outcome != "canceled" || result.ConfirmedDeletedCount == nil ||
		*result.ConfirmedDeletedCount != 0 || !result.LastSuccessAt.IsZero() {
		t.Fatalf("canceled cleanup = %+v, %v", result, err)
	}
	depCfg, err := pgxpool.ParseConfig("postgres://localhost:1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	depCfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return context.DeadlineExceeded }
	depPool, err := pgxpool.NewWithConfig(t.Context(), depCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer depPool.Close()
	if _, err := browser.RunSessionCleanup(t.Context(), depPool, "execute", time.Second); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("internal timeout during cleanup = %v, want ErrUnavailable", err)
	}
	if browser.CheckAccess(t.Context(), nil) == nil || browser.CheckAccess(t.Context(), depPool) == nil {
		t.Fatal("CheckAccess must reject nil or failing pool")
	}
	var zero browser.Server
	for _, tc := range []struct {
		name string
		auth *browser.Server
	}{
		{"zero", &zero},
		{"nil", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET /new", func(http.ResponseWriter, *http.Request) { t.Fatal("unprotected route") })
			h, err := web.New(web.LocalServer(service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 4096}), tc.auth.Handler(mux))
			if err != nil {
				t.Fatal(err)
			}
			for _, req := range []struct {
				method, path string
				want         int
			}{
				{http.MethodGet, "/livez", 200},
				{http.MethodGet, "/readyz", 200},
				{http.MethodGet, "/new", 503},
				{http.MethodGet, "/auth/login", 503},
				{http.MethodGet, "/auth/session", 503},
				{http.MethodPost, "/auth/logout", 503},
				{http.MethodPost, "/auth/logout/sso", 503},
				{http.MethodPost, "/auth/backchannel-logout", 503},
			} {
				w := httptest.NewRecorder()
				r := httptest.NewRequestWithContext(t.Context(), req.method, req.path, http.NoBody)
				h.ServeHTTP(w, r)
				if w.Code != req.want {
					t.Errorf("%s %s returned %d, want %d", req.method, req.path, w.Code, req.want)
				}
			}
		})
	}
}
