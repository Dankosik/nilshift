//go:build integration

package adoption_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/browserapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestStaffSiteAdoption(t *testing.T) {
	dir, bin := t.TempDir(), t.TempDir()
	for _, file := range []string{"go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, dir+"/"+file, read(t, "../../"+file))
	}
	check(t, os.CopyFS(dir+"/internal/platform", os.DirFS("../../internal/platform")))
	check(t, os.CopyFS(dir, os.DirFS("testdata/staff")))
	migrations := dir + "/cmd/migrate/migrations/"
	templates := dir + "/internal/platform/identity/browser/"
	write(t, migrations+"00002_sessions.sql", read(t, templates+"schema.sql"))
	write(t, migrations+"00003_grant_sessions.sql", read(t, templates+"grant_app.sql"))
	rewriteProduct(t, dir)
	assertNoTemplateReferences(t, dir)
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{name: "staff", pkg: "./cmd/api", forbidMods: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/", "github.com/nats-io/"}},
		{name: "migrate", pkg: "./cmd/migrate", forbidMods: []string{"golang.org/x/oauth2"}},
	})
	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "staff", "app")
	runAdoptedMigrate(t, bin+"/migrate", dir, cluster.Config("staff_migrator"), "applied=3")
	provider := identitytest.New(t, "staff-site", "staff-api", "badge.read")
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("staff"))
	check(t, err)
	defer func() { check(t, admin.Close(ctx)) }()
	const id = "452e01e7-5e86-4885-876b-ba0617802e87"
	_, err = admin.Exec(ctx, "INSERT INTO app.staff VALUES ($1,$2,'employee',true)", id, provider.Issuer)
	check(t, err)

	var c browserapi.Config
	c.Server = service.Server{ListenOn: freeLoopbackAddr(t), TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8}
	c.Postgres = cluster.Config("staff_app")
	c.TLS = web.TLS{CertFile: bin + "/site/server.crt", KeyFile: bin + "/site/server.key"}
	origin := "https://" + c.ListenOn
	auth := &c.Identity
	auth.Origin, auth.ClientID, auth.Audience, auth.Scope = origin, "staff-site", "staff-api", "badge.read"
	auth.Issuer, auth.CAFile = provider.Issuer, bin+"/issuer.pem"
	auth.ClientSecretFile, auth.CookieKeyFile = bin+"/secret", bin+"/key"
	auth.IdleTTL, auth.AbsoluteTTL, auth.AttemptTTL = time.Minute, time.Hour, time.Minute
	write(t, auth.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}))
	write(t, auth.ClientSecretFile, []byte(identitytest.Secret+"\n"))
	key := make([]byte, 32)
	_, err = rand.Read(key)
	check(t, err)
	write(t, auth.CookieKeyFile, key)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(probe.IssueTLS(t, bin, "site")) {
		t.Fatal("missing staff TLS root")
	}
	client := &http.Client{
		Timeout:       4 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(client.CloseIdleConnections)
	forbidden := []string{probe.Marker, identitytest.Secret, "provider-error-canary"}
	start := func() *probe.Process {
		data, err := yaml.Marshal(c)
		check(t, err)
		write(t, bin+"/site.yaml", data)
		return startHostProc(t, hostProcConfig{dir: dir, env: cleanPGEnv(os.Environ()), readyURL: origin, client: client, forbidden: forbidden}, bin+"/staff", "-f", bin+"/site.yaml")
	}
	request := func(method, url string, want int, cookies ...*http.Cookie) probe.HTTPResult {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, url, http.NoBody)
		check(t, err)
		req.Header.Set("Origin", origin)
		for _, cookie := range cookies {
			req.AddCookie(cookie)
		}
		result := probe.SendWith(client, req, 4096)
		if result.Err != nil || result.Status != want || result.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s: got %d error %v, want %d no-store", method, req.URL.Path, result.Status, result.Err, want)
		}
		return result
	}
	login := func(subject string) (string, []*http.Cookie) {
		res := request(http.MethodGet, origin+"/auth/login", http.StatusFound)
		return provider.Authorize(t, res.Header.Get("Location"), subject, rand.Text()), (&http.Response{Header: res.Header}).Cookies()
	}
	site := start()
	request(http.MethodPost, origin+"/", http.StatusUnauthorized)
	request(http.MethodGet, origin+"/missing", http.StatusUnauthorized)
	request(http.MethodGet, origin+"/badge", http.StatusUnauthorized)
	redirect, cookies := login("unknown")
	request(http.MethodGet, redirect, http.StatusForbidden, cookies...)
	redirect, cookies = login("employee")
	stopHostProc(t, site, "staff", forbidden...)
	auth.PreviousCookieKeyFiles = []string{auth.CookieKeyFile}
	auth.CookieKeyFile = bin + "/next-key"
	_, err = rand.Read(key)
	check(t, err)
	write(t, auth.CookieKeyFile, key)
	site = start()
	result := request(http.MethodGet, redirect, http.StatusSeeOther, cookies...)
	var session *http.Cookie
	for _, cookie := range (&http.Response{Header: result.Header}).Cookies() {
		if cookie.Name == identity.SessionCookie && cookie.Value != "" {
			session = cookie
		}
	}
	if session == nil || !session.Secure || !session.HttpOnly {
		t.Fatal("missing secure staff session")
	}
	forbidden = append(forbidden, session.Value)
	redirect, cookies = login("employee")
	provider.Down(true)
	request(http.MethodGet, redirect, http.StatusServiceUnavailable, cookies...)
	request(http.MethodGet, origin+"/readyz", http.StatusOK)
	badge := request(http.MethodGet, origin+"/badge", http.StatusOK, session)
	if string(badge.Body) != `"`+id+`"` {
		t.Fatal("wrong employee during outage")
	}
	for _, grant := range []string{"DELETE ON app.identity_sessions", "SELECT ON app.staff"} {
		_, err = admin.Exec(ctx, "REVOKE "+grant+" FROM staff_app")
		check(t, err)
		request(http.MethodGet, origin+"/readyz", http.StatusServiceUnavailable)
		_, err = admin.Exec(ctx, "GRANT "+grant+" TO staff_app")
		check(t, err)
		request(http.MethodGet, origin+"/readyz", http.StatusOK)
	}
	_, err = admin.Exec(ctx, "UPDATE app.staff SET active=false")
	check(t, err)
	request(http.MethodGet, origin+"/badge", http.StatusForbidden, session)
	request(http.MethodPost, origin+"/auth/logout", http.StatusNoContent, session)
	request(http.MethodGet, origin+"/badge", http.StatusUnauthorized, session)
	home := request(http.MethodGet, origin+"/", http.StatusOK)
	if !strings.Contains(string(home.Body), `href="/auth/login"`) || home.Header.Get("Referrer-Policy") != "no-referrer" {
		t.Fatal("signed-out home did not offer private navigation to login")
	}
	stopHostProc(t, site, "staff", forbidden...)

	startupFailure := func(cause string) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(deadline, bin+"/staff", "-f", bin+"/site.yaml")
		cmd.Env = cleanPGEnv(os.Environ())
		out, err := cmd.CombinedOutput()
		assertLogsRedacted(t, string(out), forbidden...)
		if err == nil || !strings.Contains(string(out), "phase=startup outcome=failed cause="+cause) {
			t.Fatalf("expected %s at startup, got %v and %s", cause, err, out)
		}
	}
	startupFailure("trust_unavailable")
	provider.Down(false)
	_, err = admin.Exec(ctx, "REVOKE SELECT ON app.staff FROM staff_app")
	check(t, err)
	startupFailure("postgres_target")
}
