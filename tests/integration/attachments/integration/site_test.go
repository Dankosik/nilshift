//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/attachments/internal/app"
)

type site struct {
	database
	issuer                                 *identitytest.Provider
	tenant, ticket, second, other, foreign string
	bin                                    string
	config                                 app.Config
	client                                 *http.Client
}

func newSite(t *testing.T) *site {
	t.Helper()
	dir := t.TempDir()
	cfg, err := service.Load[app.Config]("../cmd/api/attachments.yaml")
	check(t, err)
	s := &site{
		database: newDatabase(t),
		issuer:   identitytest.New(t, "ticket-web", "ticket-api", "attachments.access uploads.write"),
		tenant:   uuid.New().String(), ticket: uuid.New().String(), second: uuid.New().String(), other: uuid.New().String(), foreign: uuid.New().String(),
		bin: dir + "/server",
	}
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", s.bin, "../cmd/api").CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(probe.IssueTLS(t, dir, "api"))
	s.client = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		ExpectContinueTimeout: 2 * time.Second,
	}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Cleanup(s.client.CloseIdleConnections)
	cfg.TLS.CertFile = dir + "/api/server.crt"
	cfg.TLS.KeyFile = dir + "/api/server.key"
	cfg.Identity.Issuer = s.issuer.Issuer
	cfg.Identity.CAFile = dir + "/issuer.crt"
	check(t, os.WriteFile(cfg.Identity.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.issuer.Certificate().Raw}), 0o600))
	cfg.Postgres = s.cluster.Config("attachments_app")
	cfg.S3.CAFile = cfg.Identity.CAFile
	cfg.S3.Endpoint = "https://127.0.0.1:1"
	cfg.S3.AccessKeyIDFile = dir + "/storage-access"
	cfg.S3.SecretAccessKeyFile = dir + "/storage-secret"
	check(t, os.WriteFile(cfg.S3.AccessKeyIDFile, []byte("offline-access"), 0o600))
	check(t, os.WriteFile(cfg.S3.SecretAccessKeyFile, []byte("offline-secret"), 0o600))
	s.config = cfg
	s.seed(t)
	return s
}

func (s *site) seed(t *testing.T) {
	t.Helper()
	author := uuid.New().String()
	s.exec(t, `INSERT INTO app.account(issuer,subject,tenant_id,account_id) VALUES
 ($1,'author',$2,$3),($1,'staff',$2,gen_random_uuid()),($1,'other',$2,gen_random_uuid()),($1,'foreign',$4,$3)`,
		s.issuer.Issuer, s.tenant, author, s.foreign)
	s.exec(t, `INSERT INTO app.ticket VALUES ($1,$2),($1,$3),($1,$4),($5,$2)`, s.tenant, s.ticket, s.second, s.other, s.foreign)
	s.exec(t, `INSERT INTO app.ticket_member (tenant_id,ticket_id,account_id,role,active)
 SELECT tenant_id,ticket_id,account_id,CASE WHEN subject='staff' THEN 'staff' ELSE 'author' END,true
 FROM app.account JOIN app.ticket USING (tenant_id)
 WHERE subject IN ('staff','foreign') OR (subject='author' AND ticket_id<>$1) OR (subject='other' AND ticket_id=$1)`, s.other)
}

type replica struct {
	*site
	*probe.Process
	url string
}

func (s *site) start(t *testing.T) *replica {
	t.Helper()
	cfg := s.config
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	cfg.ListenOn = listener.Addr().String()
	check(t, listener.Close())
	raw, err := json.Marshal(cfg)
	check(t, err)
	path := t.TempDir() + "/config.yaml"
	check(t, os.WriteFile(path, raw, 0o600))
	r := &replica{s, probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 8 * time.Second}, s.bin, "-f", path), "https://" + cfg.ListenOn}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.url+"/readyz", http.NoBody)
	check(t, err)
	_, err = backoff.Retry(ctx, func() (bool, error) {
		select {
		case <-r.Done():
			return false, backoff.Permanent(errors.New("API exited"))
		default:
		}
		if got := probe.SendWith(r.client, req.Clone(ctx), 4096); got.Status != 200 {
			return false, errors.New("API not ready")
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)))
	if err != nil {
		t.Fatalf("startup: %v %s", err, r.Output())
	}
	return r
}

func (r *replica) request(t *testing.T, subject, method, path, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, r.url+path, strings.NewReader(body))
	check(t, err)
	if subject != "" {
		req.Header.Set("Authorization", "Bearer "+r.issuer.Access(t, subject, "session", "ticket-api"))
	}
	return req
}

func (r *replica) post(t *testing.T, subject, ticket, key, body string) *http.Request {
	t.Helper()
	req := r.request(t, subject, http.MethodPost, "/v1/tickets/"+ticket+"/uploads", body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	return req
}

func (r *replica) send(t *testing.T, req *http.Request, status int, code string) probe.HTTPResult {
	t.Helper()
	res := probe.SendWith(r.client, req, 4096)
	check(t, res.Err)
	if res.Status != status || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("want %d no-store, got %d %s", status, res.Status, res.Body)
	}
	switch {
	case code != "":
		var problem struct {
			Code   string `json:"code"`
			Status int    `json:"status"`
			Title  string `json:"title"`
		}
		check(t, json.Unmarshal(res.Body, &problem, json.RejectUnknownMembers(true)))
		if res.Media != "application/problem+json" || problem.Code != code || problem.Status != status || problem.Title == "" {
			t.Fatalf("want %d %s, got %s", status, code, res.Body)
		}
	case status == http.StatusNoContent:
		if len(res.Body) != 0 {
			t.Fatal("204 carried content")
		}
	case res.Media != "application/json":
		t.Fatalf("unexpected media %s", res.Media)
	}
	return res
}

func (r *replica) pending(t *testing.T, req *http.Request) <-chan probe.HTTPResult {
	t.Helper()
	ch := make(chan probe.HTTPResult, 1)
	go func() { defer close(ch); ch <- probe.SendWith(r.client, req, 4096) }()
	t.Cleanup(func() { <-ch })
	return ch
}

const file = `{"filename":"fixture.txt","size":3,"sha256":"ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0="}`

func (s *site) count(t *testing.T, want int) {
	t.Helper()
	var uploads, receipts int
	check(t, s.admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.attachment_upload),
	(SELECT count(*) FROM app.request_receipt)`).Scan(&uploads, &receipts))
	if uploads != want || receipts != want {
		t.Fatalf("uploads=%d receipts=%d want %d", uploads, receipts, want)
	}
}
