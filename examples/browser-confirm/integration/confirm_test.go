//go:build integration

package browserconfirm_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/browser-confirm"
	"example.com/backend/examples/browser-confirm/internal/api"
	"example.com/backend/examples/browser-confirm/internal/handler"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/examples/browser-confirm/schema"
	"example.com/backend/internal/platform/browserapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	auth      = "internal/platform/identity/browser/"
	schemaSQL = "examples/browser-confirm/schema/migrations/00001_browser_confirm.sql"
)

func TestAppRoleCanConfirmButCannotRegisterEmployees(t *testing.T) {
	cluster := pgtest.Start(t)
	ctx := t.Context()
	cluster.Prepare(t, "confirmations", "app")
	opts := schema.Options()
	opts.Config = cluster.Config("confirmations_migrator")
	for _, want := range []int{5, 0} {
		if applied, err := migrate.Run(ctx, opts); err != nil || applied != want {
			t.Fatalf("applied %d, want %d, error %v", applied, want, err)
		}
	}
	const role = "confirmations_app"
	pool, err := pgxpool.New(ctx, cluster.DSN("confirmations_migrator"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "INSERT INTO employees VALUES (gen_random_uuid(), 'issuer', 'employee')"); err != nil {
		t.Fatal(err)
	}
	rolePool, err := pgxpool.New(ctx, cluster.DSN(role))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rolePool.Close)
	server, _ := testSite(t, rolePool, nil, nil)
	ready := func() bool {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", http.NoBody))
		return w.Code == http.StatusOK
	}
	if !ready() {
		t.Fatal("ready returned false under least-privilege app role")
	}
	t.Run("session cleanup", func(t *testing.T) {
		testSessionCleanup(t, cluster, rolePool)
	})
	tag, err := rolePool.Exec(ctx, `INSERT INTO confirmations(account_id, value)
		SELECT account_id, 5 FROM employees WHERE issuer = 'issuer' AND subject = 'employee'`)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("app did not confirm the linked employee: %v", err)
	}
	_, err = rolePool.Exec(ctx, "INSERT INTO employees VALUES (gen_random_uuid(), 'issuer', 'new-customer')")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected insufficient privilege for employee registration, got %v", err)
	}
	for _, revoke := range []struct {
		priv, table string
	}{
		{"SELECT", "employees"},
		{"INSERT", "confirmations"},
		{"DELETE", "identity_sessions"},
		{"DELETE", "identity_session_revocations"},
	} {
		if _, err := pool.Exec(ctx, "REVOKE "+revoke.priv+" ON "+revoke.table+" FROM "+role); err != nil {
			t.Fatal(err)
		}
		if ready() {
			t.Fatalf("ready returned true after revoking %s on %s", revoke.priv, revoke.table)
		}
		if revoke.table == "identity_sessions" {
			got, err := browser.RunSessionCleanup(ctx, rolePool, "execute", time.Second)
			if !errors.Is(err, identity.ErrUnavailable) || got.Outcome != "error" || !got.LastSuccessAt.IsZero() {
				t.Fatalf("cleanup without DELETE = %+v, %v", got, err)
			}
		}
		if _, err := pool.Exec(ctx, "GRANT "+revoke.priv+" ON "+revoke.table+" TO "+role); err != nil {
			t.Fatal(err)
		}
		if !ready() {
			t.Fatalf("ready returned false after restoring %s on %s", revoke.priv, revoke.table)
		}
	}
	if _, err := pool.Exec(ctx, "GRANT INSERT (subject) ON employees TO confirmations_app"); err != nil {
		t.Fatal(err)
	}
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("unexpected employee grant: %v", err)
	}
}

func TestEmployeeMatchRequiresExactPair(t *testing.T) {
	pool := identitytest.Pool(t, pgtest.Start(t).AdminDSN("postgres"))
	identitytest.Apply(t, pool, schemaSQL)
	ctx := t.Context()
	const issuer = "https://id.example/realms/invitations"
	id := uuid.New()
	if _, err := pool.Exec(ctx, "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'Employee')", id, issuer); err != nil {
		t.Fatal(err)
	}
	resolve := svc.Employees(pool)
	for _, login := range []bool{true, false} {
		for _, pair := range [][2]string{{issuer + "/other", "Employee"}, {issuer, "employee"}, {issuer, "new-customer"}} {
			if got, err := resolve(ctx, browser.AccountQuery{Issuer: pair[0], Subject: pair[1], Provision: login}); !errors.Is(err, browser.ErrForbidden) || got != uuid.Nil() {
				t.Fatalf("unlinked pair %q on login=%v returned %s, %v", pair, login, got, err)
			}
		}
		if got, err := resolve(ctx, browser.AccountQuery{Issuer: issuer, Subject: "Employee", Provision: login}); err != nil || got != id {
			t.Fatalf("linked pair on login=%v returned %s, %v", login, got, err)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM employees").Scan(&count); err != nil || count != 1 {
		t.Fatalf("employee count %d, %v", count, err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE employees RENAME TO unavailable"); err != nil {
		t.Fatal(err)
	}
	if got, err := resolve(ctx, browser.AccountQuery{Issuer: issuer, Subject: "Employee", Provision: true}); err == nil || errors.Is(err, browser.ErrForbidden) || got != uuid.Nil() {
		t.Fatalf("missing table was not reported as a storage error, got %s, %v", got, err)
	}
}

const origin = "https://app.example.com"

func testSite(t *testing.T, pool *pgxpool.Pool, accounts browser.Accounts, configure func(*pgxpool.Config)) (*web.Server, *identitytest.Provider) {
	t.Helper()
	const scope = "invitations.write"
	idp := identitytest.New(t, "invitations-web", "invitations-api", scope)
	trust, err := identity.NewTrust(identity.Config{
		Issuer: idp.Issuer, Roots: idp.Roots, MaxAge: time.Minute,
		RefreshInterval: time.Second, Timeout: time.Second, MaxBytes: 65536, Now: idp.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	cfg := browser.Config{
		Origin: origin, ClientID: "invitations-web", Audience: "invitations-api",
		Scope: scope, ClientSecret: identitytest.Secret,
		CookieKey:  bytes.Repeat([]byte{1}, 32),
		AttemptTTL: time.Minute, IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour,
		TokenTimeout: time.Second,
	}
	c := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 65536, MaxConcurrent: 8}
	if accounts == nil && configure == nil {
		server, err := browserconfirm.New(c, cfg, trust, pool)
		if err != nil {
			t.Fatal(err)
		}
		return server, idp
	}
	if accounts == nil {
		accounts = svc.Employees(pool)
	}
	handlerPool := pool
	if configure != nil {
		hCfg := pool.Config()
		configure(hCfg)
		handlerPool, err = pgxpool.NewWithConfig(t.Context(), hCfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(handlerPool.Close)
		if err := handlerPool.Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	site := browserapi.Site{
		Accounts:    func(*pgxpool.Pool) browser.Accounts { return accounts },
		CheckAccess: svc.CheckAccess,
		Mount: func(mux *http.ServeMux, _ *pgxpool.Pool, c service.Server) error {
			confirmation, err := svc.New(handlerPool, c.MaxBytes, c.TimeoutMillis)
			if err != nil {
				return err
			}
			return handler.Mount(mux, confirmation)
		},
	}
	server, err := site.Local(c, cfg, trust, pool)
	if err != nil {
		t.Fatal(err)
	}
	return server, idp
}

func TestInvitationsReadyAndConfirmBoundaries(t *testing.T) {
	cluster := pgtest.Start(t)
	dsn := cluster.AdminDSN("postgres")
	setupServer := func(t *testing.T, accounts browser.Accounts, configure func(*pgxpool.Config)) (http.Handler, *identitytest.Provider, *pgxpool.Pool) {
		t.Helper()
		pool := identitytest.Pool(t, dsn)
		identitytest.Apply(t, pool, auth+"schema.sql", schemaSQL)
		server, idp := testSite(t, pool, accounts, configure)
		return server, idp, pool
	}
	login := func(t *testing.T, api http.Handler, idp *identitytest.Provider) *http.Cookie {
		t.Helper()
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/auth/login", http.NoBody))
		if w.Code != http.StatusFound {
			t.Fatalf("login returned %d", w.Code)
		}
		cb := idp.Authorize(t, w.Header().Get("Location"), "employee", "sid-1")
		cbReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, cb, http.NoBody)
		for _, c := range w.Result().Cookies() {
			cbReq.AddCookie(c)
		}
		w = httptest.NewRecorder()
		api.ServeHTTP(w, cbReq)
		if w.Code != http.StatusSeeOther {
			t.Fatalf("callback returned %d", w.Code)
		}
		var sess *http.Cookie
		for _, c := range w.Result().Cookies() {
			if c.Name == identity.SessionCookie && c.Value != "" {
				sess = c
			}
		}
		if sess == nil {
			t.Fatal("missing session cookie")
		}
		sReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/auth/session", http.NoBody)
		sReq.AddCookie(sess)
		w = httptest.NewRecorder()
		api.ServeHTTP(w, sReq)
		if w.Code != http.StatusOK {
			t.Fatalf("session returned %d", w.Code)
		}
		var view struct {
			AccountID uuid.UUID `json:"accountId"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil || view.AccountID == uuid.Nil() {
			t.Fatalf("invalid session body %q (%v)", w.Body.String(), err)
		}
		return sess
	}

	t.Run("readiness", func(t *testing.T) {
		api, _, pool := setupServer(t, nil, nil)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/readyz", http.NoBody))
		if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("readyz returned %d cache-control=%q, want 200 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
		if _, err := pool.Exec(t.Context(), "ALTER TABLE confirmations RENAME TO confirmations_offline"); err != nil {
			t.Fatal(err)
		}
		w = httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/readyz", http.NoBody))
		if w.Code != http.StatusServiceUnavailable || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("readyz without confirmations returned %d cache-control=%q, want 503 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
		if _, err := pool.Exec(t.Context(), "ALTER TABLE confirmations_offline RENAME TO confirmations"); err != nil {
			t.Fatal(err)
		}
		w = httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/readyz", http.NoBody))
		if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("readyz after restore returned %d cache-control=%q, want 200 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
		w = httptest.NewRecorder()
		unauth := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		unauth.Header.Set("Content-Type", "application/json")
		api.ServeHTTP(w, unauth)
		if w.Code != http.StatusUnauthorized || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unauthenticated confirm returned %d cache-control=%q, want 401 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
	})

	t.Run("repeated-confirmations-and-lost-commit-reply", func(t *testing.T) {
		ctx := t.Context()
		gate := cluster.Gate(t, "postgres")
		server, idp, pool := setupServer(t, nil, func(cfg *pgxpool.Config) {
			cfg.ConnConfig.Port = netip.MustParseAddrPort(gate.Config.Address).Port()
			cfg.MaxConns = 1
		})
		id := uuid.New()
		if _, err := pool.Exec(ctx, "INSERT INTO employees VALUES ($1, $2, 'employee')", id, idp.Issuer); err != nil {
			t.Fatal(err)
		}
		sess := login(t, server, idp)
		confirm := func(ctx context.Context) *httptest.ResponseRecorder {
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
			r.Header.Set("Origin", origin)
			r.Header.Set("Content-Type", "application/json")
			r.AddCookie(sess)
			w := httptest.NewRecorder()
			server.ServeHTTP(w, r)
			return w
		}
		count := func(want int) {
			t.Helper()
			var n int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM confirmations WHERE account_id=$1 AND value=5", id).Scan(&n); err != nil || n != want {
				t.Fatalf("got %d confirmations, want %d (%v)", n, want, err)
			}
		}
		for range 2 {
			w := confirm(ctx)
			var got api.ConfirmResponse
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.AccountID != id.String() || got.Value != 5 {
				t.Fatalf("ordinary confirmation returned %d %s", w.Code, w.Body)
			}
		}
		count(2)
		expectProblem := func(w *httptest.ResponseRecorder, want api.Problem) {
			t.Helper()
			var got api.Problem
			h := w.Result().Header
			if w.Code != int(want.Status) || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" ||
				h.Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &got, json.RejectUnknownMembers(true)) != nil || got != want {
				t.Fatalf("got %d %v %s, want %+v", w.Code, h, w.Body, want)
			}
		}
		short, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
		defer cancel()
		expectProblem(confirm(short), api.Problem{Status: 504, Code: "timeout", Title: "Gateway Timeout"})
		count(2)

		operator, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer operator.Release()
		if _, err := operator.Exec(ctx, `CREATE FUNCTION hold_confirmation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	PERFORM pg_advisory_xact_lock(9132);
	RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER hold_confirmation AFTER INSERT ON confirmations
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_confirmation();`); err != nil {
			t.Fatal(err)
		}
		tx, err := operator.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(9132)"); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		var reply *httptest.ResponseRecorder
		go func() {
			defer close(done)
			reply = confirm(ctx)
		}()
		defer func() {
			gate.Drop()
			<-done
		}()
		pgtest.AwaitSQL(t, operator.Conn(), time.Second, 5*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
		gate.Hold()
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		gate.Wait(t)
		count(3)
		gate.Drop()
		<-done
		expectProblem(reply, api.Problem{Status: 500, Code: "outcome_unknown", Title: "Check the outcome before another confirmation"})
		expectProblem(confirm(ctx), api.Problem{Status: 503, Code: "dependency_unavailable", Title: "A dependency is unavailable"})
		count(3)
	})

	t.Run("db-error-unavailable", func(t *testing.T) {
		api, idp, pool := setupServer(t, nil, nil)
		if _, err := pool.Exec(t.Context(), "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'employee')", uuid.New(), idp.Issuer); err != nil {
			t.Fatal(err)
		}
		sess := login(t, api, idp)
		if _, err := pool.Exec(t.Context(), "ALTER TABLE confirmations RENAME TO confirmations_offline"); err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		r.Header.Set("Content-Type", "application/json")
		r.AddCookie(sess)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusServiceUnavailable || w.Header().Get("Cache-Control") != "no-store" ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusServiceUnavailable || problem.Code != "dependency_unavailable" {
			t.Fatalf("non-FK DB error returned status=%d cache-control=%q body=%q, want 503 dependency_unavailable no-store",
				w.Code, w.Header().Get("Cache-Control"), w.Body.String())
		}
	})

	t.Run("deleted-employee-fk", func(t *testing.T) {
		ghostID := uuid.New()
		api, idp, _ := setupServer(t, func(context.Context, browser.AccountQuery) (uuid.UUID, error) {
			return ghostID, nil
		}, nil)
		sess := login(t, api, idp)
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		r.Header.Set("Content-Type", "application/json")
		r.AddCookie(sess)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusForbidden ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusForbidden || problem.Code != "forbidden" {
			t.Fatalf("FK 23503 returned status=%d body=%q, want 403 forbidden", w.Code, w.Body.String())
		}
	})

	t.Run("canceled-context", func(t *testing.T) {
		tracer := &cancelOnInsert{}
		api, idp, pool := setupServer(t, nil, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = tracer })
		if _, err := pool.Exec(t.Context(), "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'employee')", uuid.New(), idp.Issuer); err != nil {
			t.Fatal(err)
		}
		sess := login(t, api, idp)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		tracer.cancel = stop
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		r.Header.Set("Content-Type", "application/json")
		r.AddCookie(sess)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		if !tracer.triggered {
			t.Fatal("ConfirmHandler never reached INSERT INTO confirmations")
		}
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusInternalServerError ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusInternalServerError || problem.Code != "internal" {
			t.Fatalf("canceled confirm returned %d (%s), want 500 internal", w.Code, w.Body.String())
		}
	})
}

type cancelOnInsert struct {
	cancel    context.CancelFunc
	triggered bool
}

func (c *cancelOnInsert) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if c.cancel != nil && strings.Contains(data.SQL, "INSERT INTO confirmations") {
		c.triggered = true
		c.cancel()
	}
	return ctx
}

func (*cancelOnInsert) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
