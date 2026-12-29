//go:build integration

package authentication_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func captureLogs(t testing.TB) *probe.SyncBuffer {
	t.Helper()
	buf := &probe.SyncBuffer{}
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

type sessionTest struct {
	provider *identitytest.Provider
	pool     *pgxpool.Pool
	cfg      browser.Config
	account  uuid.UUID
}

func (s authSuite) newSessionTest(t *testing.T) sessionTest {
	t.Helper()
	pool := pgtest.Pool(t, s.dsn)
	pgtest.Apply(t, pool, "internal/platform/identity/browser/schema.sql")
	p := identitytest.New(t, "portal", "api", "write")
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return sessionTest{provider: p, pool: pool, account: uuid.New(), cfg: sessionConfig(key)}
}

func sessionConfig(key []byte) browser.Config {
	return browser.Config{
		Origin: origin, ClientID: "portal", Audience: "api", Scope: "write",
		ClientSecret: identitytest.Secret, IdleTTL: time.Hour, AbsoluteTTL: 2 * time.Hour,
		AttemptTTL: time.Minute, TokenTimeout: 3 * time.Second,
		CookieKey: key,
	}
}

func (f sessionTest) replica(t *testing.T) *sessionReplica {
	t.Helper()
	return f.withPool(t, f.pool.Config())
}

func (f sessionTest) withPool(t *testing.T, cfg *pgxpool.Config) *sessionReplica {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	trust, err := identity.NewTrust(identity.Config{
		Issuer: f.provider.Issuer, Roots: f.provider.Roots, MaxAge: 5 * time.Second,
		RefreshInterval: time.Second, Timeout: 2 * time.Second, MaxBytes: 65536, Now: f.provider.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	srv, err := browser.New(f.cfg, trust, pool, browser.Accounts{Lookup: func(_ context.Context, db *pgxpool.Pool, q browser.Identity) (uuid.UUID, error) {
		if db != pool {
			t.Error("account lookup did not receive the replica pool")
		}
		if q.Issuer != f.provider.Issuer || q.Subject != "employee" {
			t.Error("session identity changed")
			return uuid.Nil(), browser.ErrForbidden
		}
		return f.account, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /account", func(w http.ResponseWriter, r *http.Request) {
		id, ok := browser.AccountID(r.Context())
		if !ok || id != f.account {
			t.Error("protected request changed the local account")
		}
		w.WriteHeader(http.StatusOK)
	})
	server, err := web.New(web.LocalServer(service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 65536, MaxConcurrent: 8}), srv.Handler(mux))
	if err != nil {
		t.Fatal(err)
	}
	return &sessionReplica{Handler: server, auth: srv, pool: pool, trust: trust}
}

type sessionReplica struct {
	http.Handler
	auth  *browser.Server
	pool  *pgxpool.Pool
	trust *identity.Trust
}

func (s authSuite) testBrowserAuthorizationPreservesMultipartCleanup(t *testing.T) {
	f := s.newSessionTest(t)
	rep := f.replica(t)
	c := f.login(t, rep, "device-a")
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	srv := httptest.NewTestServer(t, rep.auth.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(0); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		files, err := os.ReadDir(temp)
		if err != nil || len(files) != 1 {
			t.Errorf("expected one multipart spill file, got %d (%v)", len(files), err)
		}
		w.WriteHeader(http.StatusNoContent)
	})))
	srv.Start()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("file", "upload.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write([]byte("upload")); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/upload", &body)
	if err != nil {
		t.Fatal(err)
	}
	r.AddCookie(c)
	r.Header.Set("Origin", origin)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := srv.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("upload returned HTTP %d", resp.StatusCode)
	}
	srv.Close()
	files, err := os.ReadDir(temp)
	if err != nil || len(files) != 0 {
		t.Fatalf("multipart files remaining after request: %d (%v)", len(files), err)
	}
}

func (f sessionTest) login(t *testing.T, s *sessionReplica, sid string, previous ...*http.Cookie) *http.Cookie {
	t.Helper()
	w := expect(t, s, get("/auth/login", previous...), 302)
	location := w.Header().Get("Location")
	binding := cookie(t, w, http.SameSiteLaxMode)
	callback := f.provider.Authorize(t, location, "employee", sid)
	w = expect(t, s, get(callback, append(previous, binding)...), 303)
	return cookie(t, w, http.SameSiteStrictMode)
}

func (f sessionTest) check(t *testing.T, s *sessionReplica, c *http.Cookie, touch bool, status int) {
	t.Helper()
	if touch {
		expect(t, s, get("/account", c), status)
		return
	}
	w := expect(t, s, get(session, c), status)
	if status == http.StatusOK && !bytes.Contains(w.Body.Bytes(), []byte(f.account.String())) {
		t.Fatal("session changed the local account")
	}
}

func (s authSuite) testSessionReturns503AfterPoolWaitExpires(t *testing.T) {
	f := s.newSessionTest(t)
	cfg := f.pool.Config()
	cfg.MaxConns = 1
	rep := f.withPool(t, cfg)
	c := f.login(t, rep, "device-a")
	srv := httptest.NewTestServer(t, rep)
	srv.Start()
	conn, err := rep.pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+session, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	r.AddCookie(c)
	resp, err := srv.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var problem struct {
		Code string `json:"code"`
	}
	if err := json.UnmarshalRead(resp.Body, &problem); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable || problem.Code != "dependency_unavailable" || len(resp.Cookies()) != 0 {
		t.Fatalf("session pool wait returned %d %q with %d cookies", resp.StatusCode, problem.Code, len(resp.Cookies()))
	}
	conn.Release()
	f.check(t, rep, c, false, http.StatusOK)
}

func (s authSuite) testSessionProtectionAndCheckConstraints(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	rep := f.replica(t)
	c1 := f.login(t, rep, "device-a")
	c2 := f.login(t, rep, "device-b")
	expect(t, rep, post(logout, c1, ""), 204)
	f.check(t, rep, c1, false, 401)
	f.check(t, rep, c2, false, 200)
	if _, err := f.pool.Exec(ctx, "UPDATE identity_sessions SET account_id=$1", uuid.New()); err != nil {
		t.Fatal(err)
	}
	f.check(t, rep, c2, false, 403)
	_, err := f.pool.Exec(ctx, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		VALUES (sha256('nil-account'::bytea), '00000000-0000-0000-0000-000000000000', $1, $2, 'u', 'sid',
		        clock_timestamp()+interval '1 minute', clock_timestamp()+interval '1 minute')`, f.provider.Issuer, f.cfg.ClientID)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.CheckViolation {
		t.Fatalf("nil account_id insert = %v, want check violation 23514", err)
	}
}

func (s authSuite) testSessionTableRejectsUnrelatedRole(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = tx.Rollback(cleanCtx)
	}()
	role := "outsider_" + uuid.New().String()[:8]
	schema := f.pool.Config().ConnConfig.RuntimeParams["search_path"]
	if _, err := tx.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+"; SET LOCAL ROLE "+role); err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, "SELECT cookie_hash FROM identity_sessions")
	if denied, ok := errors.AsType[*pgconn.PgError](err); !ok || denied.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected insufficient_privilege, got %v", err)
	}
}

func (s authSuite) testPruneSkipsLockedRowsAndDeletesInBatches(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	cfg := f.pool.Config().Copy()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "75ms"
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "250ms"
	rep := f.withPool(t, cfg)

	live := f.login(t, rep, "live")
	if _, err := f.pool.Exec(ctx, "UPDATE identity_sessions SET idle_until=statement_timestamp()+interval '1 minute'"); err != nil {
		t.Fatal(err)
	}
	f.check(t, rep, live, true, http.StatusOK)
	var renewed bool
	if err := f.pool.QueryRow(ctx, "SELECT idle_until>statement_timestamp()+interval '30 minutes' FROM identity_sessions").Scan(&renewed); err != nil || !renewed {
		t.Fatalf("active session was not renewed before cleanup: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		SELECT sha256(('s' || g)::bytea), gen_random_uuid(), $1, $2, 'u', 'sid',
		       clock_timestamp()-interval '1 minute', clock_timestamp()-interval '1 minute'
		FROM generate_series(1, 1005) g`, f.provider.Issuer, f.cfg.ClientID); err != nil {
		t.Fatal(err)
	}

	hold, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = hold.Rollback(cleanCtx)
	}()
	if _, err := hold.Exec(ctx, "SELECT 1 FROM identity_sessions WHERE cookie_hash=sha256('s1'::bytea) FOR UPDATE"); err != nil {
		t.Fatal(err)
	}

	preview, err := browser.RunSessionCleanup(ctx, rep.pool, "preview", 5*time.Second)
	if err != nil || preview.EligibleCount == nil || *preview.EligibleCount != 1005 {
		t.Fatalf("preview with a locked row = %+v, %v", preview, err)
	}
	cleanup := func(t *testing.T, want int64) {
		t.Helper()
		result, err := browser.RunSessionCleanup(t.Context(), rep.pool, "execute", 5*time.Second)
		if err != nil || result.ConfirmedDeletedCount == nil || *result.ConfirmedDeletedCount != want {
			t.Fatalf("cleanup = %+v, %v, want %d confirmed deletions", result, err, want)
		}
	}
	cleanup(t, 1004)
	var sessions int
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 2 {
		t.Fatalf("sessions remaining = %d, want 2 (1 live + 1 locked expired) (%v)", sessions, err)
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	cleanup(t, 1)
	cleanup(t, 0)
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 1 {
		t.Fatalf("sessions after unlock = %d, want 1 (%v)", sessions, err)
	}
	f.check(t, rep, live, false, 200)

	t.Run("pending touch after deletion", func(t *testing.T) {
		ready, resume := make(chan struct{}), make(chan struct{})
		cfg := f.pool.Config()
		cfg.PrepareConn = func(ctx context.Context, _ *pgx.Conn) (bool, error) {
			close(ready)
			select {
			case <-resume:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		peer := f.withPool(t, cfg)
		release := sync.OnceFunc(func() { close(resume) })
		var wg sync.WaitGroup
		defer func() {
			release()
			wg.Wait()
		}()
		var status int
		wg.Go(func() {
			status = send(peer, get("/account", live)).Code
		})
		select {
		case <-ready:
		case <-time.After(3 * time.Second):
			t.Fatal("protected request never reached session storage")
		}
		if _, err := f.pool.Exec(ctx, "UPDATE identity_sessions SET idle_until=statement_timestamp()"); err != nil {
			t.Fatal(err)
		}
		cleanup(t, 1)
		release()
		wg.Wait()
		if status != http.StatusUnauthorized {
			t.Fatalf("pending touch after deletion returned %d", status)
		}
		if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 0 {
			t.Fatalf("sessions after pending touch = %d, %v", sessions, err)
		}
	})
}

func (s authSuite) testReadyRequiresEveryBrowserPrivilege(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	schema := f.pool.Config().ConnConfig.RuntimeParams["search_path"]
	role := schema + "_ready_app"
	if _, err := f.pool.Exec(ctx, "CREATE ROLE "+role+
		"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT, INSERT, UPDATE, DELETE ON identity_sessions, identity_session_revocations TO "+role); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := f.pool.Exec(cleanCtx, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Errorf("drop role %s: %v", role, err)
		}
	})
	roleCfg := f.pool.Config().Copy()
	roleCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+role)
		return err
	}
	rolePool, err := pgxpool.NewWithConfig(ctx, roleCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rolePool.Close)
	if err := browser.CheckAccess(ctx, rolePool); err != nil {
		t.Fatalf("CheckAccess failed with all required browser grants: %v", err)
	}
	for _, priv := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
		t.Run("identity_sessions/"+priv, func(t *testing.T) {
			subCtx := t.Context()
			if _, err := f.pool.Exec(subCtx, "REVOKE "+priv+" ON identity_sessions FROM "+role); err != nil {
				t.Fatal(err)
			}
			restored := false
			t.Cleanup(func() {
				if restored {
					return
				}
				cleanCtx, cancel := cleanupContext(t)
				defer cancel()
				if _, err := f.pool.Exec(cleanCtx, "GRANT "+priv+" ON identity_sessions TO "+role); err != nil {
					t.Errorf("restore %s on identity_sessions for %s: %v", priv, role, err)
				}
			})
			if browser.CheckAccess(subCtx, rolePool) == nil {
				t.Fatalf("CheckAccess succeeded after revoking %s on identity_sessions", priv)
			}
			if _, err := f.pool.Exec(subCtx, "GRANT "+priv+" ON identity_sessions TO "+role); err != nil {
				t.Fatal(err)
			}
			restored = true
			if err := browser.CheckAccess(subCtx, rolePool); err != nil {
				t.Fatalf("CheckAccess failed after restoring %s on identity_sessions: %v", priv, err)
			}
		})
	}
}
