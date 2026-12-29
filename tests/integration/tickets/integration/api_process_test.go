//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/tlsroots"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/api"
	"example.com/backend/tests/integration/tickets/internal/app"
	"example.com/backend/tests/integration/tickets/internal/export"
)

type apiFixture struct {
	Admin    *pgx.Conn
	Client   *http.Client
	CAFile   string
	Config   app.Config
	Issuer   string
	provider *identitytest.Provider
	binary   string
}

func newAPI(t *testing.T, db *pgtest.Cluster) *apiFixture {
	t.Helper()
	dir := t.TempDir()
	cfg, err := service.Load[app.Config]("../cmd/api/tickets.yaml")
	tickettest.Check(t, err)
	cfg.Postgres = db.Config("tickets_app")
	tickettest.Check(t, mtls.Write(dir))
	cfg.TLS.CertFile, cfg.TLS.KeyFile = dir+"/server.pem", dir+"/server.key"
	site := &apiFixture{
		Admin:  tickettest.Connect(t, db.AdminDSN("tickets")),
		Config: cfg, CAFile: dir + "/ca.pem", binary: dir + "/api",
	}
	roots, err := tlsroots.LoadFile(site.CAFile)
	tickettest.Check(t, err)
	site.Client = &http.Client{
		Timeout:       4 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(site.Client.CloseIdleConnections)
	site.useIssuer(t, tickettest.Issuer)
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", site.binary, "../cmd/api")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build Tickets API: %v\n%s", err, out)
	}
	return site
}

func (s *apiFixture) useIssuer(t *testing.T, fixtureIssuer string) {
	t.Helper()
	id := &s.Config.Identity
	s.provider = identitytest.New(t, id.ClientID, id.Audience, "exports.read")
	s.Issuer = s.provider.Issuer
	id.Issuer, id.CAFile = s.Issuer, t.TempDir()+"/issuer.pem"
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.provider.Certificate().Raw})
	tickettest.Check(t, os.WriteFile(id.CAFile, cert, 0o600))
	_, err := s.Admin.Exec(t.Context(), "UPDATE app.ticket_users SET issuer=$1 WHERE issuer=$2", s.Issuer, fixtureIssuer)
	tickettest.Check(t, err)
}

func (s *apiFixture) Token(t *testing.T, subject, sid, scopes string) string {
	t.Helper()
	return s.provider.SignAccess(t, map[string]any{"sub": subject, "sid": sid, "scope": scopes})
}

func (s *apiFixture) Start(t *testing.T, tenantID string, accepting bool) (string, *probe.Process) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	tickettest.Check(t, err)
	cfg := s.Config
	cfg.ListenOn = listener.Addr().String()
	tickettest.Check(t, listener.Close())
	cfg.TenantID, cfg.Accepting = tenantID, accepting
	data, err := yaml.Marshal(cfg)
	tickettest.Check(t, err)
	file := t.TempDir() + "/api.yaml"
	tickettest.Check(t, os.WriteFile(file, data, 0o600))
	process := probe.StartProcess(t, probe.ProcessConfig{}, s.binary, "-f", file)
	base := "https://" + cfg.ListenOn
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = backoff.Retry(ctx, func() (int, error) {
		if _, exited := process.ExitCode(); exited {
			return 0, backoff.Permanent(errors.New("API exited during startup"))
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/readyz", http.NoBody)
		if err != nil {
			return 0, backoff.Permanent(err)
		}
		got := probe.SendWith(s.Client, req, 4096)
		if got.Status != http.StatusOK {
			return got.Status, errors.New("API is not ready")
		}
		return got.Status, got.Err
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)))
	if err != nil {
		t.Fatalf("Tickets startup: %v\n%s", err, process.Output())
	}
	return base, process
}

func apiRequest(t *testing.T, url, token, body string, keys ...string) *http.Request {
	t.Helper()
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	tickettest.Check(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for _, k := range keys {
		req.Header.Add("Idempotency-Key", k)
	}
	return req
}

func apiCheck(t *testing.T, result probe.HTTPResult, status int, code string) {
	t.Helper()
	if result.Err != nil || result.Status != status || !slices.Equal(result.Header.Values("Cache-Control"), []string{"no-store"}) {
		var problem api.Problem
		if result.Media == "application/problem+json" {
			_ = json.Unmarshal(result.Body, &problem)
		}
		t.Fatalf("got %d %s %v (%v), want %d no-store", result.Status, problem.Code, result.Header, result.Err, status)
	}
	if code == "" {
		return
	}
	var p api.Problem
	tickettest.Check(t, json.Unmarshal(result.Body, &p, json.RejectUnknownMembers(true)))
	if result.Media != "application/problem+json" || int(p.Status) != status || p.Code != code || p.Title == "" ||
		(status == http.StatusForbidden || status == http.StatusNotFound || status == http.StatusGone) && p.Title != http.StatusText(status) ||
		len(result.Header.Values("Location")) != 0 || len(result.Header.Values("Content-Disposition")) != 0 {
		t.Fatalf("want %d %s, got %v %s", status, code, result.Header, result.Body)
	}
}

func apiSend(t *testing.T, site *apiFixture, req *http.Request, status int, code string) probe.HTTPResult {
	t.Helper()
	got := probe.SendWith(site.Client, req, export.MaxCSVBytes)
	apiCheck(t, got, status, code)
	if status == http.StatusUnauthorized {
		challenge := "Bearer"
		if req.Header.Get("Authorization") != "" {
			challenge = `Bearer error="invalid_token"`
		}
		if got.Header.Get("WWW-Authenticate") != challenge {
			t.Fatalf("want %q challenge, got %q", challenge, got.Header.Get("WWW-Authenticate"))
		}
	}
	return got
}

func apiReceipt(t *testing.T, result probe.HTTPResult) string {
	t.Helper()
	var receipt api.AcceptedTicketExport
	tickettest.Check(t, json.Unmarshal(result.Body, &receipt, json.RejectUnknownMembers(true)))
	delay, err := strconv.Atoi(result.Header.Get("Retry-After"))
	if result.Media != "application/json" || err != nil || delay < 1 || !strict.ValidUUID(receipt.ExportID) ||
		!slices.Equal(result.Header.Values("Location"), []string{"/v1/ticket-exports/" + receipt.ExportID}) {
		t.Fatalf("invalid receipt %v %s", result.Header, result.Body)
	}
	return receipt.ExportID
}
