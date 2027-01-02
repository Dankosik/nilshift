package browserapi_test

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/browserapi"
	"example.com/backend/internal/platform/web/pgapi"
)

func TestBrowserPreflight(t *testing.T) {
	fix := postgrestest.WriteFixture(t, "secret-canary")
	opts := browserapi.Options{Owner: "staff", ServiceName: "staff-site", StartupTimeout: time.Second}
	site := browserapi.Site[browserapi.Config]{
		Accounts: browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
			t.Fatal("preflight looked up an account")
			return uuid.Nil(), nil
		}},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { t.Fatal("preflight queried PostgreSQL"); return nil },
		Mount: func(*http.ServeMux, *pgxpool.Pool, browserapi.Config, *proc.Scope) error {
			t.Fatal("preflight mounted a handler")
			return nil
		},
	}
	var c browserapi.Config
	c.Server = service.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 1500, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8}
	c.Postgres = fix.Config("staff", "staff_app")
	c.Identity.ClientID = "staff"
	c.Identity.Issuer = "https://issuer.example"
	c.Identity.CAFile = fix.CAFile
	c.Identity.Origin = "https://staff.example"
	c.Identity.ClientSecretFile = fix.PasswordFile
	c.Identity.CookieKeyFile = t.TempDir() + "/key-canary"
	c.Identity.AttemptTTL = time.Minute
	c.Identity.IdleTTL = time.Hour
	c.Identity.AbsoluteTTL = time.Hour
	if err := c.Identity.Validate(); err != nil {
		t.Fatalf("standalone OIDC settings require no secret files: %v", err)
	}
	if err := service.ValidateConfig(&c); err != nil {
		t.Fatalf("valid session settings require no secret files: %v", err)
	}
	for _, test := range []struct {
		field  string
		mutate func(*browserapi.Config)
	}{
		{"Issuer", func(c *browserapi.Config) { c.Identity.Issuer, c.Identity.Origin = "", "" }},
		{"Origin", func(c *browserapi.Config) { c.Identity.Origin = "http://staff.example" }},
	} {
		bad := c
		test.mutate(&bad)
		if d, ok := configerr.Details(bad.Identity.Validate()); !ok || d.Field != test.field {
			t.Errorf("expected standalone identity to reject %s, got %+v", test.field, d)
		}
		if d, ok := configerr.Details(service.ValidateConfig(&bad)); !ok || d.Field != test.field {
			t.Errorf("expected invalid %s before reading secrets, got %+v", test.field, d)
		}
		if d, ok := configerr.Details(browserapi.Run(t.Context(), opts, bad, site)); !ok || d.Field != test.field {
			t.Errorf("expected startup to reject %s before reading secrets, got %+v", test.field, d)
		}
	}
	for _, incomplete := range []browserapi.Site[browserapi.Config]{
		{},
		{Mount: site.Mount},
		{CheckAccess: site.CheckAccess},
		{Accounts: site.Accounts},
		{Mount: site.Mount, CheckAccess: site.CheckAccess},
		{Mount: site.Mount, Accounts: site.Accounts},
		{CheckAccess: site.CheckAccess, Accounts: site.Accounts},
	} {
		if err := browserapi.Run(t.Context(), opts, browserapi.Config{}, incomplete); !errors.Is(err, configerr.ErrAssembly) {
			t.Errorf("incomplete site with invalid config %+v = %v, want ErrAssembly", incomplete, err)
		}
		if err := browserapi.Run(t.Context(), opts, c, incomplete); !errors.Is(err, configerr.ErrAssembly) {
			t.Errorf("incomplete site %+v = %v, want ErrAssembly", incomplete, err)
		}
		if srv, res, err := browserapi.Local(service.LocalConfig{
			Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 1024,
		}, browser.Config{}, nil, nil, incomplete); srv != nil || res != nil || !errors.Is(err, configerr.ErrAssembly) {
			t.Errorf("Local incomplete site %+v = (%v, %v, %v), want ErrAssembly", incomplete, srv, res, err)
		}
	}
	badWriteOpts := opts
	shortBudget := postgres.DefaultWriteBudget()
	shortBudget.MinimumRequest = 2 * time.Second
	badWriteOpts.Writes = []postgres.WriteBudget{shortBudget}
	if d, ok := configerr.Details(browserapi.Run(t.Context(), badWriteOpts, c, site)); !ok || d.Field != "TimeoutMillis" || d.Reason != string(configerr.Conflict) {
		t.Fatalf("conflicting write budget before reading secrets = %+v", d)
	}
	if err := os.WriteFile(c.Identity.CookieKeyFile, make([]byte, 32), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, path := range []string{"ClientSecretFile", "CookieKeyFile", "PreviousCookieKeyFiles"} {
		bad := c
		switch path {
		case "ClientSecretFile":
			bad.Identity.ClientSecretFile = dir
		case "CookieKeyFile":
			bad.Identity.CookieKeyFile = dir
		case "PreviousCookieKeyFiles":
			bad.Identity.PreviousCookieKeyFiles = []string{dir}
		}
		err := browserapi.Run(t.Context(), opts, bad, site)
		d, ok := configerr.Details(err)
		if !errors.Is(err, regfile.ErrNotRegular) || !ok || d.Field != path || d.Reason != "not_regular" || strings.Contains(err.Error(), dir) {
			t.Errorf("%s lost file type: %v", path, err)
		}
	}
	for _, test := range []struct {
		field  string
		mutate func(*browserapi.Config)
	}{
		{"ClientSecretFile", func(c *browserapi.Config) { c.Identity.ClientSecretFile = c.Identity.CookieKeyFile }},
		{"CookieKeyFile", func(c *browserapi.Config) { c.Identity.CookieKeyFile = fix.PasswordFile }},
		{"PreviousCookieKeyFiles", func(c *browserapi.Config) { c.Identity.PreviousCookieKeyFiles = []string{fix.PasswordFile} }},
		{"CertFile", func(*browserapi.Config) {}},
	} {
		t.Run(test.field, func(t *testing.T) {
			bad := c
			test.mutate(&bad)
			err := browserapi.Run(t.Context(), opts, bad, site)
			d, ok := configerr.Details(err)
			if !ok || d.Field != test.field || strings.Contains(err.Error(), "canary") {
				t.Fatalf("expected safe preflight failure for %s, got %v", test.field, err)
			}
		})
	}
}

type productSiteConfig struct {
	browserapi.Config `yaml:",inline"`
	Brand             string `yaml:"Brand"`
}

func (c productSiteConfig) Validate() error {
	if c.Brand == "" {
		return configerr.New("site").Field("Brand", configerr.Required)
	}
	return nil
}

func TestProductConfigAndScopeCleanup(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "secret-canary")
	dir := peertest.WriteStandardPKI(t, time.Now())
	idp := identitytest.New(t, "staff", "staff-api", "staff.read")
	idp.Down(true)
	issuerCA := filepath.Join(dir, "issuer.pem")
	if err := os.WriteFile(issuerCA, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: idp.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	cookieKey := filepath.Join(dir, "cookie.key")
	if err := os.WriteFile(cookieKey, bytes.Repeat([]byte{1}, 32), 0o600); err != nil {
		t.Fatal(err)
	}
	var base browserapi.Config
	base.Server = service.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 1500, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8}
	base.TLS = web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")}
	base.Postgres = fix.Config("staff", "staff_app")
	base.Identity.ClientID = "staff"
	base.Identity.Issuer = idp.Issuer
	base.Identity.CAFile = issuerCA
	base.Identity.Origin = "https://staff.example"
	base.Identity.ClientSecretFile = fix.PasswordFile
	base.Identity.CookieKeyFile = cookieKey
	base.Identity.AttemptTTL = time.Minute
	base.Identity.IdleTTL = time.Hour
	base.Identity.AbsoluteTTL = time.Hour

	opts := browserapi.Options{Owner: "staff", ServiceName: "staff-site", StartupTimeout: time.Second}
	cfg := productSiteConfig{Config: base, Brand: "acme"}

	denyAccounts := browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
		return uuid.Nil(), browser.ErrForbidden
	}}

	badBrand := cfg
	badBrand.Brand = ""
	if d, ok := configerr.Details(browserapi.Run(t.Context(), opts, badBrand, browserapi.Site[productSiteConfig]{
		Accounts:    denyAccounts,
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Mount: func(*http.ServeMux, *pgxpool.Pool, productSiteConfig, *proc.Scope) error {
			t.Fatal("invalid brand reached mount")
			return nil
		},
	})); !ok || d.Component != "site" || d.Field != "Brand" {
		t.Fatalf("invalid product field = %+v", d)
	}

	badBase := cfg
	badBase.Identity.Origin = "http://staff.example"
	if d, ok := configerr.Details(browserapi.Run(t.Context(), opts, badBase, browserapi.Site[productSiteConfig]{
		Accounts:    denyAccounts,
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Mount: func(*http.ServeMux, *pgxpool.Pool, productSiteConfig, *proc.Scope) error {
			t.Fatal("invalid embedded base reached mount")
			return nil
		},
	})); !ok || d.Field != "Origin" {
		t.Fatalf("shadowed base validation skipped: %+v", d)
	}

	schemaErr := &pgconn.PgError{Code: pgerrcode.UndefinedTable}
	var schemaRuns int
	schemaFailSite := browserapi.Site[productSiteConfig]{
		Accounts: denyAccounts,
		CheckSchema: func(context.Context, *pgxpool.Pool) error {
			schemaRuns++
			return schemaErr
		},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Mount: func(*http.ServeMux, *pgxpool.Pool, productSiteConfig, *proc.Scope) error {
			t.Fatal("failed CheckSchema still reached Mount")
			return nil
		},
	}
	schemaRunErr := browserapi.Run(t.Context(), opts, cfg, schemaFailSite)
	phase, cause := pgapi.Failure(schemaRunErr)
	if !errors.Is(schemaRunErr, postgres.ErrTarget) || phase != "startup" || cause != "postgres_target" || schemaRuns != 1 {
		t.Fatalf("CheckSchema failure = %v (%s/%s, runs=%d), want postgres.ErrTarget startup/postgres_target", schemaRunErr, phase, cause, schemaRuns)
	}

	var gotBrand string
	var closed int
	site := browserapi.Site[productSiteConfig]{
		Accounts: denyAccounts,
		CheckSchema: func(context.Context, *pgxpool.Pool) error {
			schemaRuns++
			return nil
		},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Mount: func(_ *http.ServeMux, pool *pgxpool.Pool, c productSiteConfig, life *proc.Scope) error {
			gotBrand = c.Brand
			return life.OnClose(func(context.Context) error {
				closed++
				if postgrestest.IsClosedPool(t.Context(), pool) {
					t.Error("pool closed before mounted scope resource")
				}
				return nil
			})
		},
	}
	err := browserapi.Run(t.Context(), opts, cfg, site)
	if !errors.Is(err, web.ErrTrust) || gotBrand != "acme" || closed != 1 || schemaRuns != 2 {
		t.Fatalf("startup failure unwind: err=%v brand=%q closed=%d schemaRuns=%d", err, gotBrand, closed, schemaRuns)
	}
}

func TestSiteHomeAndMiddleware(t *testing.T) {
	idp := identitytest.New(t, "staff", "staff-api", "staff.read")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: idp.Issuer, Roots: idp.Roots, MaxAge: time.Minute,
		RefreshInterval: time.Second, Timeout: time.Second, MaxBytes: 65536, Now: idp.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	localCfg := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 4}
	browserCfg := browser.Config{
		Origin: "https://staff.example", ClientID: "staff", Audience: "staff-api", Scope: "staff.read",
		ClientSecret: identitytest.Secret, CookieKey: bytes.Repeat([]byte{1}, 32),
		AttemptTTL: time.Minute, IdleTTL: time.Hour, AbsoluteTTL: time.Hour,
	}
	pool := postgrestest.UnreachablePool(t)
	var unwound int
	nilMWSite := browserapi.Site[browserapi.Config]{
		Accounts: browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
			return uuid.Nil(), browser.ErrForbidden
		}},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Middleware:  func(http.Handler) http.Handler { return nil },
		Mount: func(_ *http.ServeMux, _ *pgxpool.Pool, _ browserapi.Config, life *proc.Scope) error {
			return life.OwnClose(func() { unwound++ })
		},
	}
	if srv, res, err := browserapi.Local(localCfg, browserCfg, trust, pool, nilMWSite); srv != nil || res != nil || !errors.Is(err, configerr.ErrAssembly) || unwound != 1 {
		t.Fatalf("nil-returning middleware = (%v, %v, %v) unwound=%d, want ErrAssembly with cleanup", srv, res, err, unwound)
	}
	typedNilHome := browserapi.Site[browserapi.Config]{
		Home: http.HandlerFunc(nil),
		Accounts: browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
			return uuid.Nil(), browser.ErrForbidden
		}},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Mount:       func(*http.ServeMux, *pgxpool.Pool, browserapi.Config, *proc.Scope) error { return nil },
	}
	typedNilSrv, typedNilRes, err := browserapi.Local(localCfg, browserCfg, trust, pool, typedNilHome)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := proc.CleanupContext(t.Context(), time.Time{}, time.Second)
		defer cancel()
		if err := typedNilRes.Close(cleanup); err != nil {
			t.Errorf("close typed-nil home resources: %v", err)
		}
	})
	homeRec := httptest.NewRecorder()
	typedNilSrv.ServeHTTP(homeRec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://staff.example/", http.NoBody))
	if homeRec.Code != http.StatusUnauthorized {
		t.Fatalf("typed-nil Home GET / = %d, want 401", homeRec.Code)
	}

	var localClosed int
	var scopedReadyCalls int
	scopedReadyErr := errors.New("scoped dep unavailable")
	site := browserapi.Site[browserapi.Config]{
		Home: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("home")) }),
		Accounts: browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
			return uuid.Nil(), browser.ErrForbidden
		}},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Middleware: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Site-Edge", "enabled")
				next.ServeHTTP(w, r)
			})
		},
		Mount: func(_ *http.ServeMux, _ *pgxpool.Pool, c browserapi.Config, life *proc.Scope) error {
			if c.MaxBytes != 4096 || life == nil {
				t.Errorf("unexpected local mount inputs: maxBytes=%d life=%v", c.MaxBytes, life)
			}
			if err := life.Require(func(context.Context) error {
				scopedReadyCalls++
				return scopedReadyErr
			}); err != nil {
				return err
			}
			return life.OwnClose(func() { localClosed++ })
		},
	}
	srv, resources, err := browserapi.Local(localCfg, browserCfg, trust, pool, site)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := proc.CleanupContext(t.Context(), time.Time{}, time.Second)
		defer cancel()
		if err := resources.Close(cleanup); err != nil {
			t.Errorf("close local browserapi resources: %v", err)
		}
		if localClosed != 1 {
			t.Errorf("localClosed = %d, want 1", localClosed)
		}
	})
	live := httptest.NewRecorder()
	srv.ServeHTTP(live, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://staff.example/livez", http.NoBody))
	if live.Code != http.StatusOK || live.Header().Get("X-Site-Edge") != "" {
		t.Fatalf("/livez entered middleware: code=%d headers=%v", live.Code, live.Header())
	}
	ready := httptest.NewRecorder()
	srv.ServeHTTP(ready, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://staff.example/readyz", http.NoBody))
	if ready.Code != http.StatusServiceUnavailable || scopedReadyCalls != 1 {
		t.Fatalf("/readyz scoped check: code=%d calls=%d, want 503 with 1 call", ready.Code, scopedReadyCalls)
	}
	for _, tc := range []struct {
		method, target, body string
		want                 int
	}{
		{http.MethodGet, "https://staff.example/", "", http.StatusOK},
		{http.MethodHead, "https://staff.example/", "", http.StatusOK},
		{http.MethodGet, "https://staff.example/", "body", http.StatusBadRequest},
		{http.MethodPost, "https://staff.example/", "", http.StatusUnauthorized},
		{http.MethodGet, "https://staff.example/%2F", "", http.StatusUnauthorized},
	} {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader(tc.body)))
		if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Referrer-Policy") != "no-referrer" || w.Header().Get("X-Site-Edge") != "enabled" {
			t.Fatalf("%s %s (body=%q) = %d %v, want %d with privacy and middleware headers", tc.method, tc.target, tc.body, w.Code, w.Header(), tc.want)
		}
	}
}
