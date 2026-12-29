//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/jobs/mailapi"
)

const (
	team         = "10000000-0000-4000-8000-000000000001"
	principal    = "20000000-0000-4000-8000-000000000001"
	key          = "30000000-0000-4000-8000-000000000001"
	email        = "alex@example.test"
	changedEmail = "second@example.test"
	collection   = "/v1/invitations"
)

type site struct {
	config            postgres.Config
	control, observer *pgx.Conn
	issuer            *bearertest.Issuer
}

func newSite(t *testing.T) *site {
	t.Helper()
	var db struct {
		App      postgres.Config `json:"App"`
		Observer string          `json:"Observer"`
		Control  string          `json:"Control"`
	}
	data, err := os.ReadFile(os.Getenv("INVITATIONS_TEST_CONFIG"))
	if err != nil || json.Unmarshal(data, &db) != nil || db.Observer == "" || db.Control == "" {
		t.Fatal("INVITATIONS_TEST_CONFIG must point to a configuration file for a fresh Invitations database")
	}
	s := &site{config: db.App, issuer: bearertest.NewIssuer(t)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s.control = connect(t, ctx, db.Control)
	s.observer = connect(t, ctx, db.Observer)
	_, err = s.control.Exec(ctx, "INSERT INTO app.invitation_accounts (issuer, subject, account_id) VALUES ($1,'user',$2)", s.issuer.URL, principal)
	if err != nil {
		t.Fatalf("seed account: %T", err)
	}
	_, err = s.control.Exec(ctx, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, team, principal)
	if err != nil {
		t.Fatalf("seed team: %T", err)
	}
	return s
}

func connect(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to test database: %T", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := conn.Close(closeCtx); err != nil {
			t.Errorf("close test connection: %T", err)
		}
	})
	return conn
}

func appPool(t *testing.T, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), app.Options().StartupTimeout)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "invitations", cfg)
	if err != nil {
		t.Fatalf("open application pool: %T", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func (s *site) mountTraced(t *testing.T, cfg postgres.Config, tracer pgx.QueryTracer) http.Handler {
	t.Helper()
	cfg.MaxConns = 1
	base := appPool(t, cfg)
	settings := base.Config()
	base.Close()
	settings.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(t.Context(), settings)
	if err != nil {
		t.Fatalf("open traced application pool: %T", err)
	}
	t.Cleanup(pool.Close)
	return s.mount(t, pool)
}

func (s *site) mount(t *testing.T, pool *pgxpool.Pool) http.Handler {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), app.Options().StartupTimeout)
	defer cancel()
	trust := s.issuer.Trust(t)
	auth, err := identity.Bearer(trust, identity.Profile{ClientID: "web", Audience: "api"}, app.Options().Scope)
	if err != nil {
		t.Fatalf("configure token verification: %T", err)
	}
	serverCfg := service.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 512, MaxConcurrent: 8}
	cfg := app.Config{TeamID: team, Server: serverCfg}
	mux := http.NewServeMux()
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		checks, err := mailapi.Mount()(pool, app.MailConfig{Config: cfg}, extra)
		if err != nil {
			return err
		}
		if err := identity.Protect(mux, checks.Routes...); err != nil {
			return err
		}
		if err := checks.Schema(ctx); err != nil {
			return err
		}
		return checks.Access(ctx)
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		if err := resources.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatalf("mount invitations: %T", err)
	}
	if err := resources.CheckAccess(ctx); err != nil {
		t.Fatalf("check mail producer access: %T", err)
	}
	server, err := web.NewWithAuth(ctx, cfg.Server, mux, auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil })
	if err != nil {
		t.Fatalf("configure HTTP: %T", err)
	}
	return server
}

func (s *site) createRequest(t *testing.T, address string) *http.Request {
	t.Helper()
	body, err := json.Marshal(map[string]string{"email": address})
	if err != nil {
		t.Fatal("encode invitation")
	}
	token := s.issuer.AccessToken(t, identity.Profile{ClientID: "web", Audience: "api"}, "user", "invitations.create", "invitations.get")
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, collection, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	req.Header.Set("Content-Type", "application/json")
	return req
}

func requireCreated(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	resp := rec.Result()
	defer resp.Body.Close()
	return createdID(t, resp.StatusCode, resp.Header, rec.Body.Bytes())
}

func createdID(t *testing.T, status int, header http.Header, body []byte) string {
	t.Helper()
	if status != http.StatusCreated {
		t.Fatalf("create returned HTTP %d, want 201", status)
	}
	if !slices.Equal(header.Values("Cache-Control"), []string{"no-store"}) ||
		!slices.Equal(header.Values("Content-Type"), []string{"application/json; charset=utf-8"}) {
		t.Fatal("expected a non-cacheable JSON creation response")
	}
	var result struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(body, &result, json.RejectUnknownMembers(true)) != nil {
		t.Fatal("invalid invitation response")
	}
	id, err := uuid.Parse(result.ID)
	if err != nil || id == uuid.Nil() || result.ID != id.String() || !slices.Equal(header.Values("Location"), []string{collection + "/" + result.ID}) {
		t.Fatal("invalid invitation ID or Location")
	}
	return result.ID
}

func (s *site) create(t *testing.T, api http.Handler, address string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, s.createRequest(t, address))
	return rec
}

func requireCreateProblem(t *testing.T, rec *httptest.ResponseRecorder, status int, code, id string) {
	t.Helper()
	res := rec.Result()
	defer res.Body.Close()
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	if res.StatusCode != status || json.UnmarshalRead(res.Body, &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Status != status || problem.Code != code || problem.Title == "" {
		t.Fatalf("unexpected create response (HTTP %d), want %d %s", res.StatusCode, status, code)
	}
	if !slices.Equal(res.Header.Values("Content-Type"), []string{"application/problem+json"}) ||
		!slices.Equal(res.Header.Values("Cache-Control"), []string{"no-store"}) || len(res.Header.Values("Location")) != 0 {
		t.Fatalf("wrong problem headers for %s", code)
	}
	details := strings.ToLower(fmt.Sprint(res.Header, problem.Title))
	for _, private := range []string{id, email, changedEmail, team, principal, key, "idempotency_payload_mismatch"} {
		if private != "" && strings.Contains(details, private) {
			t.Fatalf("private invitation data in %s response", code)
		}
	}
}
