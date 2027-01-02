package browserapi_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/web/browserapi"
)

func TestBrowserPreflight(t *testing.T) {
	fix := postgrestest.WriteFixture(t, "secret-canary")
	opts := browserapi.Options{Owner: "staff", ServiceName: "staff-site", StartupTimeout: time.Second}
	site := browserapi.Site{
		Accounts: browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
			t.Fatal("preflight looked up an account")
			return uuid.Nil(), nil
		}},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { t.Fatal("preflight queried PostgreSQL"); return nil },
		Mount: func(*http.ServeMux, *pgxpool.Pool, service.Server) error {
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
		{"Audience", func(c *browserapi.Config) { c.Identity.Scope = "staff.read" }},
		{"IdleTTL", func(c *browserapi.Config) { c.Identity.IdleTTL = 0 }},
		{"AbsoluteTTL", func(c *browserapi.Config) { c.Identity.AbsoluteTTL = time.Minute }},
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
	for _, incomplete := range []browserapi.Site{{}, {Mount: site.Mount}, {CheckAccess: site.CheckAccess}} {
		if err := browserapi.Run(t.Context(), opts, c, incomplete); !errors.Is(err, configerr.ErrAssembly) {
			t.Errorf("incomplete site %+v = %v, want ErrAssembly", incomplete, err)
		}
		if srv, err := browserapi.Local(service.LocalConfig{
			Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 1024,
		}, browser.Config{}, nil, nil, incomplete); srv != nil || !errors.Is(err, configerr.ErrAssembly) {
			t.Errorf("Local incomplete site %+v = (%v, %v), want ErrAssembly", incomplete, srv, err)
		}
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

func TestSiteHome(t *testing.T) {
	idp := identitytest.New(t, "staff", "staff-api", "staff.read")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: idp.Issuer, Roots: idp.Roots, MaxAge: time.Minute,
		RefreshInterval: time.Second, Timeout: time.Second, MaxBytes: 65536, Now: idp.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	site := browserapi.Site{
		Home: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("home")) }),
		Accounts: browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
			return uuid.Nil(), browser.ErrForbidden
		}},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Mount:       func(*http.ServeMux, *pgxpool.Pool, service.Server) error { return nil },
	}
	srv, err := browserapi.Local(
		service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 4},
		browser.Config{
			Origin: "https://staff.example", ClientID: "staff", Audience: "staff-api", Scope: "staff.read",
			ClientSecret: identitytest.Secret, CookieKey: bytes.Repeat([]byte{1}, 32),
			AttemptTTL: time.Minute, IdleTTL: time.Hour, AbsoluteTTL: time.Hour,
		},
		trust, postgrestest.UnreachablePool(t), site,
	)
	if err != nil {
		t.Fatal(err)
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
		if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("%s %s (body=%q) = %d %v, want %d with privacy headers", tc.method, tc.target, tc.body, w.Code, w.Header(), tc.want)
		}
	}
}
