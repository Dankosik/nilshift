//go:build integration

package main_test

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

var notesBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "notes-bin-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	notesBin = filepath.Join(dir, "notes")
	if out, err := exec.CommandContext(context.Background(), "go", "build", "-mod=readonly", "-o", notesBin, "../cmd/notes").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build Notes: %v\n%s\n", err, out)
		_ = os.RemoveAll(dir)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func TestNotes(t *testing.T) {
	s := newSite(t)
	for _, tc := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"protected", s.protected},
		{"prior_receipt", s.priorReceipt},
		{"direct", s.directEdit},
		{"same_key", func(t *testing.T) { s.concurrentEdits(t, true) }},
		{"same_revision", func(t *testing.T) { s.concurrentEdits(t, false) }},
		{"edit_revocation", s.editRevocation},
		{"legacy_rename", s.legacyRename},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.reset(t)
			tc.run(t)
		})
	}
}

type site struct {
	cluster     *pgtest.Cluster
	admin       *pgx.Conn
	issuer      *identitytest.Provider
	client      *http.Client
	config      bearerapi.Config
	bin, caFile string
}

type replica struct {
	*probe.Process
	url string
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newSite(t *testing.T) *site {
	t.Helper()
	dir := t.TempDir()
	s := &site{bin: notesBin, caFile: dir + "/api/ca.crt"}
	s.cluster = pgtest.Start(t)
	db := s.cluster.Provision(t, "..")
	var err error
	s.admin, err = pgx.Connect(t.Context(), s.cluster.AdminDSN("notes"))
	if err != nil {
		t.Fatal("cannot connect to isolated database")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		check(t, s.admin.Close(ctx))
	})
	s.config, err = service.Load[bearerapi.Config]("../etc/notes.yaml")
	check(t, err)
	c := &s.config
	c.Postgres = db.App
	s.issuer = identitytest.New(t, "notes-web", "notes-api", "notes.read notes.write")
	c.Identity.Issuer = s.issuer.Issuer
	c.Identity.CAFile = dir + "/issuer.crt"
	check(t, os.WriteFile(c.Identity.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.issuer.Certificate().Raw}), 0o600))
	probe.IssueTLS(t, dir, "api")
	c.TLS.CertFile = dir + "/api/server.crt"
	c.TLS.KeyFile = dir + "/api/server.key"
	roots, err := tlsroots.LoadFile(s.caFile)
	check(t, err)
	s.client = &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}}
	t.Cleanup(s.client.CloseIdleConnections)
	s.reset(t)
	return s
}

func (s *site) reset(t *testing.T) {
	t.Helper()
	s.exec(t, `TRUNCATE app.edit, app.note RESTART IDENTITY CASCADE`)
	s.exec(t, `INSERT INTO app.space_member(issuer,subject,space_id,actor,can_read,can_edit) VALUES
 ($1,'alice',1,7,true,true), ($1,'bob',1,8,true,true), ($1,'reader',1,9,true,false), ($1,'eve',2,7,true,true)
 ON CONFLICT (issuer, subject) DO UPDATE SET can_read=EXCLUDED.can_read, can_edit=EXCLUDED.can_edit`, s.issuer.Issuer)
}

func (s *site) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := s.admin.Exec(t.Context(), query, args...)
	check(t, err)
}

func (s *site) cleanupExec(t *testing.T, query string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	_, err := s.admin.Exec(ctx, query, args...)
	check(t, err)
}

func (s *site) start(t *testing.T) replica {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	cfg := s.config
	cfg.ListenOn = l.Addr().String()
	check(t, l.Close())
	data, err := yaml.Marshal(cfg)
	check(t, err)
	path := t.TempDir() + "/notes.yaml"
	check(t, os.WriteFile(path, data, 0o600))
	return replica{Process: probe.StartProcess(t, probe.ProcessConfig{}, s.bin, "-f", path), url: "https://" + cfg.ListenOn}
}

func (s *site) serve(t *testing.T) replica {
	t.Helper()
	proc := s.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	_, err := backoff.Retry(ctx, func() (int, error) {
		if _, done := proc.ExitCode(); done {
			return 0, backoff.Permanent(errors.New("Notes exited at startup"))
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, proc.url+"/readyz", http.NoBody)
		if err != nil {
			return 0, backoff.Permanent(err)
		}
		res, err := s.client.Do(req)
		if err != nil {
			return 0, err
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return 0, errors.New("not ready")
		}
		return res.StatusCode, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("Notes readiness: %v", err)
	}
	return proc
}
