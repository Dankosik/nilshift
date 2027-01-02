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

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/browserapi"
	"example.com/backend/tests/authentication/confirm"
	"example.com/backend/tests/authentication/confirm/internal/api"
	"example.com/backend/tests/authentication/confirm/internal/handler"
	"example.com/backend/tests/authentication/confirm/internal/svc"
	"example.com/backend/tests/authentication/confirm/schema"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	auth      = "internal/platform/identity/browser/"
	schemaSQL = "tests/authentication/confirm/schema/migrations/00001_browser_confirm.sql"
	origin    = "https://app.example.com"
)

func TestBrowserConfirm(t *testing.T) {
	cluster := pgtest.Start(t)
	dsn := cluster.AdminDSN("postgres")
	setupServer := func(t *testing.T, accounts *browser.Accounts, configure func(*pgxpool.Config)) (http.Handler, *identitytest.Provider, *pgxpool.Pool) {
		t.Helper()
		pool := pgtest.Pool(t, dsn)
		pgtest.Apply(t, pool, auth+"schema.sql", schemaSQL)
		server, idp := testSite(t, pool, accounts, configure)
		return server, idp, pool
	}

	t.Run("app_role_and_migrations", func(t *testing.T) {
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
		if err := rolePool.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		server, _ := testSite(t, rolePool, nil, nil)
		ready := func() bool {
			w := httptest.NewRecorder()
			server.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", http.NoBody))
			if w.Header().Get("Cache-Control") != "no-store" {
				t.Errorf("readyz cache-control=%q, want no-store", w.Header().Get("Cache-Control"))
			}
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
	})

	t.Run("employee_match_requires_exact_pair", func(t *testing.T) {
		pool := pgtest.Pool(t, dsn)
		pgtest.Apply(t, pool, schemaSQL)
		ctx := t.Context()
		const issuer = "https://id.example/realms/invitations"
		id := uuid.New()
		if _, err := pool.Exec(ctx, "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'Employee')", id, issuer); err != nil {
			t.Fatal(err)
		}
		for _, pair := range [][2]string{{issuer + "/other", "Employee"}, {issuer, "employee"}, {issuer, "new-customer"}} {
			if got, err := svc.LookupEmployee(ctx, pool, browser.Identity{Issuer: pair[0], Subject: pair[1]}); !errors.Is(err, pgx.ErrNoRows) || got != uuid.Nil() {
				t.Fatalf("unlinked pair %q returned %s, %v", pair, got, err)
			}
		}
		if got, err := svc.LookupEmployee(ctx, pool, browser.Identity{Issuer: issuer, Subject: "Employee"}); err != nil || got != id {
			t.Fatalf("linked pair returned %s, %v", got, err)
		}
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM employees").Scan(&count); err != nil || count != 1 {
			t.Fatalf("employee count %d, %v", count, err)
		}
		if _, err := pool.Exec(ctx, "ALTER TABLE employees RENAME TO unavailable"); err != nil {
			t.Fatal(err)
		}
		if got, err := svc.LookupEmployee(ctx, pool, browser.Identity{Issuer: issuer, Subject: "Employee"}); err == nil || errors.Is(err, pgx.ErrNoRows) || got != uuid.Nil() {
			t.Fatalf("missing table was not reported as a storage error, got %s, %v", got, err)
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
		sess := idp.Login(t, server, origin, "employee", "sid-1")
		count := func(want int) {
			t.Helper()
			var n int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM confirmations WHERE account_id=$1 AND value=5", id).Scan(&n); err != nil || n != want {
				t.Fatalf("got %d confirmations, want %d (%v)", n, want, err)
			}
		}
		for range 2 {
			w := postConfirm(ctx, server, sess)
			var got api.ConfirmResponse
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.AccountID != id.String() || got.Value != 5 {
				t.Fatalf("ordinary confirmation returned %d %s", w.Code, w.Body)
			}
		}
		count(2)
		short, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
		defer cancel()
		expectProblem(t, postConfirm(short, server, sess), api.Problem{Status: 504, Code: "timeout", Title: "Gateway Timeout"})
		count(2)

		if _, err := pool.Exec(ctx, "ALTER TABLE confirmations RENAME TO confirmations_offline"); err != nil {
			t.Fatal(err)
		}
		expectProblem(t, postConfirm(ctx, server, sess), api.Problem{Status: 503, Code: "dependency_unavailable", Title: "A dependency is unavailable"})
		if _, err := pool.Exec(ctx, "ALTER TABLE confirmations_offline RENAME TO confirmations"); err != nil {
			t.Fatal(err)
		}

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
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(9132)"); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		done := make(chan struct{})
		var reply *httptest.ResponseRecorder
		go func() {
			defer close(done)
			reply = postConfirm(ctx, server, sess)
		}()
		defer func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cleanCancel()
			_ = tx.Rollback(cleanCtx)
			gate.Drop()
			<-done
		}()
		pgtest.AwaitSQL(t, operator.Conn(), 5*time.Second, 5*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
		gate.Hold()
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		gate.Wait(t)
		count(3)
		gate.Drop()
		<-done
		expectProblem(t, reply, api.Problem{Status: 500, Code: "outcome_unknown", Title: "Check the outcome before another confirmation"})
		expectProblem(t, postConfirm(ctx, server, sess), api.Problem{Status: 503, Code: "dependency_unavailable", Title: "A dependency is unavailable"})
		count(3)
	})

	t.Run("deleted-employee-fk", func(t *testing.T) {
		ghostID := uuid.New()
		apiSrv, idp, _ := setupServer(t, &browser.Accounts{Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
			return ghostID, nil
		}}, nil)
		sess := idp.Login(t, apiSrv, origin, "employee", "sid-1")
		expectProblem(t, postConfirm(t.Context(), apiSrv, sess), api.Problem{Status: 403, Code: "forbidden", Title: "Forbidden"})
	})

	t.Run("canceled-context", func(t *testing.T) {
		tracer := &cancelOnInsert{}
		apiSrv, idp, pool := setupServer(t, nil, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = tracer })
		if _, err := pool.Exec(t.Context(), "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'employee')", uuid.New(), idp.Issuer); err != nil {
			t.Fatal(err)
		}
		sess := idp.Login(t, apiSrv, origin, "employee", "sid-1")
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		tracer.cancel = stop
		w := postConfirm(ctx, apiSrv, sess)
		if !tracer.triggered {
			t.Fatal("ConfirmHandler never reached INSERT INTO confirmations")
		}
		expectProblem(t, w, api.Problem{Status: 499, Code: "request_canceled", Title: "Request canceled"})
	})
}

func postConfirm(ctx context.Context, server http.Handler, sess *http.Cookie) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
	r.Header.Set("Origin", origin)
	r.Header.Set("Sec-Fetch-Site", "same-origin")
	r.Header.Set("Content-Type", "application/json")
	r.AddCookie(sess)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	return w
}

func expectProblem(t *testing.T, w *httptest.ResponseRecorder, want api.Problem) {
	t.Helper()
	var got api.Problem
	h := w.Result().Header
	if w.Code != int(want.Status) || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" ||
		h.Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &got, json.RejectUnknownMembers(true)) != nil || got != want {
		t.Fatalf("got %d %v %s, want %+v", w.Code, h, w.Body, want)
	}
}

func testSite(t *testing.T, pool *pgxpool.Pool, accounts *browser.Accounts, configure func(*pgxpool.Config)) (*web.Server, *identitytest.Provider) {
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
		server, res, err := browserconfirm.New(c, cfg, trust, pool)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, cancel := proc.CleanupContext(t.Context(), time.Time{}, time.Second)
			defer cancel()
			_ = res.Close(cleanup)
		})
		return server, idp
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

	site := browserapi.Site[browserapi.Config]{
		Accounts:    browser.Accounts{Lookup: svc.LookupEmployee},
		CheckAccess: svc.CheckAccess,
		Mount: func(mux *http.ServeMux, _ *pgxpool.Pool, c browserapi.Config, _ *proc.Scope) error {
			confirmation, err := svc.New(handlerPool, c.MaxBytes, c.TimeoutMillis)
			if err != nil {
				return err
			}
			return handler.Mount(mux, confirmation)
		},
	}
	if accounts != nil {
		site.Accounts = *accounts
	}
	server, res, err := browserapi.Local(c, cfg, trust, pool, site)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := proc.CleanupContext(t.Context(), time.Time{}, time.Second)
		defer cancel()
		if err := res.Close(cleanup); err != nil {
			t.Errorf("close browserapi resources: %v", err)
		}
	})
	return server, idp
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
