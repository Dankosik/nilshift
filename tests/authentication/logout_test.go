//go:build integration

package authentication_test

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/browserapi"
)

func (s authSuite) testAccountPreparationDoesNotGrantSession(t *testing.T) {
	f := s.setup(t)
	f.exec(t, "DELETE FROM employees")
	auth, err := browser.New(f.cfg, f.trust(t), f.pool, browser.Accounts{
		OnLogin: func(ctx context.Context, pool *pgxpool.Pool, user browser.Identity) error {
			_, err := pool.Exec(ctx, "INSERT INTO employees(account_id,issuer,subject) VALUES ($1,$2,$3) ON CONFLICT (issuer,subject) DO NOTHING", account, user.Issuer, user.Subject)
			return err
		},
		Lookup: func(ctx context.Context, pool *pgxpool.Pool, user browser.Identity) (uuid.UUID, error) {
			var id uuid.UUID
			err := pool.QueryRow(ctx, "SELECT account_id FROM employees WHERE issuer=$1 AND subject=$2", user.Issuer, user.Subject).Scan(&id)
			return id, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	api := auth.Handler(nil)
	callback := f.idp.Callback(t, api, origin, "employee", "revoked")
	expect(t, f.api, f.idp.LogoutRequest(t, origin, "employee", "revoked"), http.StatusOK)
	logs := oteltest.CaptureLogs(t)
	expect(t, api, callback, http.StatusForbidden)
	f.count(t, "SELECT count(*) FROM employees WHERE subject='employee'", 1)
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	accepted := authEvent{Action: "callback", Outcome: "accepted"}
	if slices.Contains(authEvents(t, logs.String()), accepted) {
		t.Fatal("account preparation was reported as a successful login")
	}
	sessionCookie := f.idp.Login(t, api, origin, "employee", "fresh")
	if !slices.Contains(authEvents(t, logs.String()), accepted) {
		t.Fatal("confirmed login was not reported")
	}
	checkSession(t, f.api, sessionCookie)
	expect(t, f.api, f.idp.LogoutRequest(t, origin, "employee", "fresh"), http.StatusOK)
	expect(t, api, get(session, sessionCookie), http.StatusUnauthorized)
}

func (s authSuite) testSiteBodyLimits(t *testing.T) {
	f := s.setup(t)
	loginAllowed := true
	site := browserapi.Site[browserapi.Config]{
		Accounts: browser.Accounts{
			OnLogin: func(_ context.Context, pool *pgxpool.Pool, user browser.Identity) error {
				if pool != f.pool {
					t.Error("login policy did not receive the site pool")
				}
				if !loginAllowed || user.Issuer != f.idp.Issuer || user.Subject != "employee" {
					return browser.ErrForbidden
				}
				return nil
			},
			Lookup: func(_ context.Context, pool *pgxpool.Pool, _ browser.Identity) (uuid.UUID, error) {
				if pool != f.pool {
					t.Error("account lookup did not receive the site pool")
				}
				return uuid.Parse(account)
			},
		},
		CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
		Mount: func(mux *http.ServeMux, _ *pgxpool.Pool, _ browserapi.Config, _ *proc.Scope) error {
			mux.HandleFunc("POST /upload", func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseMultipartForm(1024); err != nil {
					t.Fatal(err)
				}
				w.WriteHeader(http.StatusNoContent)
			})
			mux.HandleFunc("POST /data", func(w http.ResponseWriter, r *http.Request) {
				if _, err := io.ReadAll(r.Body); err != nil {
					web.Problem(w, http.StatusRequestEntityTooLarge)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			})
			return nil
		},
	}
	c := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 256, MaxConcurrent: 8}
	api, apiRes, err := browserapi.Local(c, f.cfg, f.trust(t), f.pool, site)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := proc.CleanupContext(t.Context(), time.Time{}, time.Second)
		defer cancel()
		if err := apiRes.Close(cleanup); err != nil {
			t.Errorf("close browserapi resources: %v", err)
		}
	})
	expect(t, api, get("/"), 401)
	sessionCookie := f.idp.Login(t, api, origin, "employee", "device-a")
	loginAllowed = false
	expect(t, api, f.idp.Callback(t, api, origin, "employee", "device-b"), 403)
	expect(t, api, post("/data", sessionCookie, strings.Repeat("x", 256)), 204)
	expect(t, api, post("/data", sessionCookie, strings.Repeat("x", 257)), 413)
	upload := post("/upload", sessionCookie, "--part\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\nabc\r\n--part--\r\n")
	upload.Header.Set("Content-Type", "multipart/form-data; boundary=part")
	expect(t, api, upload, 204)
	if upload.MultipartForm == nil || len(upload.MultipartForm.File["file"]) != 1 {
		t.Fatal("server cannot clean up the authenticated upload")
	}
	c.MaxBytes = 128 << 10
	large, largeRes, err := browserapi.Local(c, f.cfg, f.trust(t), f.pool, site)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := proc.CleanupContext(t.Context(), time.Time{}, time.Second)
		defer cancel()
		if err := largeRes.Close(cleanup); err != nil {
			t.Errorf("close browserapi resources: %v", err)
		}
	})
	payload := strings.Repeat("x", 128<<10)
	expect(t, large, post("/data", sessionCookie, payload), http.StatusNoContent)
	expect(t, large, post("/data", sessionCookie, payload+"x"), http.StatusRequestEntityTooLarge)
	expect(t, api, f.idp.LogoutRequest(t, origin, "employee", "device-a"), 200)
	expect(t, api, get(session, sessionCookie), 401)
}

func (s authSuite) testSSOReturnAndGracefulDegradationWithoutEndSession(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	id := f.idp.Latest().ID
	w := expect(t, f.api, post(sso, c, ""), 303)
	u := parse(t, w.Header().Get("Location"))
	q := u.Query()
	u.RawQuery = ""
	if u.String() != f.idp.EndSessionURL() || len(q) != 3 ||
		q.Get("client_id") != f.cfg.ClientID || q.Get("post_logout_redirect_uri") != origin+"/auth/signed-out" || q.Get("state") == "" ||
		strings.Contains(w.Header().Get("Location")+w.Body.String(), id) {
		t.Fatal("unexpected end-session redirect")
	}
	binding := cookie(t, w, http.SameSiteLaxMode)
	peer := f.replica(t)
	expect(t, peer, get(session, c), 401)
	path := "/auth/signed-out?state=" + url.QueryEscape(q.Get("state"))
	expect(t, peer, get("/auth/signed-out?state=wrong", binding), 400)
	expect(t, peer, get(path), 400)
	expect(t, peer, get(path+"&state=second", binding), 400)
	expect(t, peer, get(path+"&extra=%ZZ", binding), 400)
	expect(t, peer, get(path+"&error=denied", binding), 400)
	expect(t, peer, get("http://app.example.com"+path, binding), 400)
	loginLoc, loginBinding := begin(t, peer)
	loginState := parse(t, loginLoc).Query().Get("state")
	expect(t, peer, get("/auth/signed-out?state="+url.QueryEscape(loginState), loginBinding), 400)
	w = expect(t, peer, get(path, binding), 303)
	if w.Header().Get("Location") != "/" {
		t.Fatal("signed-out return did not clear the query")
	}
	expectClearedCookie(t, w, "__Host-authorization", http.SameSiteLaxMode)
	expect(t, f.api, get(session, c), 401)
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)

	noEnd := s.setup(t)
	noEnd.idp.DisableEndSession(true)
	c2 := noEnd.login(t, "device-no-end")
	w2 := expect(t, noEnd.api, post(sso, c2, ""), 303)
	if w2.Header().Get("Location") != "/" {
		t.Fatalf("SSO logout without end_session_endpoint redirected to %q, want /", w2.Header().Get("Location"))
	}
	expect(t, noEnd.api, get(session, c2), 401)
	noEnd.count(t, "SELECT count(*) FROM identity_sessions", 0)
}

func notice(tokens ...string) *http.Request {
	form := url.Values{"logout_token": tokens}
	r := post("/auth/backchannel-logout", nil, form.Encode())
	r.Header.Del("Origin")
	r.Header.Del("Sec-Fetch-Site")
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func (s authSuite) testInvalidBackchannelLogoutCannotChangeASession(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	valid := f.idp.SignLogout(t, nil)
	wrongMedia := notice(valid)
	wrongMedia.Header.Set("Content-Type", "application/json")
	oversized := f.idp.SignLogout(t, map[string]any{"padding": strings.Repeat("a", 66000)})
	chunkedOversized := notice(oversized)
	chunkedOversized.ContentLength = -1
	withQuery := notice(valid)
	withQuery.URL.RawQuery = "extra=1"
	withBareQuery := notice(valid)
	withBareQuery.URL.ForceQuery = true
	compressed := notice(valid)
	compressed.Header.Set("Content-Encoding", "gzip")
	extraField := post("/auth/backchannel-logout", nil, url.Values{"logout_token": {valid}, "extra": {"1"}}.Encode())
	extraField.Header.Del("Origin")
	extraField.Header.Del("Sec-Fetch-Site")
	extraField.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for _, r := range []*http.Request{
		notice(f.idp.SignLogout(t, map[string]any{"sub": "other"})),
		notice(f.idp.Latest().ID), notice(valid, valid), wrongMedia,
		notice(oversized), chunkedOversized, withQuery, withBareQuery, compressed, extraField,
	} {
		expect(t, f.api, r, 400)
		checkSession(t, f.api, c)
	}
}

func (s authSuite) testBackchannelRevokesOnlyMatchingSessionsEvenOnRetry(t *testing.T) {
	f := s.setup(t)
	peer := f.replica(t)
	a, a2, b := f.login(t, "device-a"), f.login(t, "device-a"), f.login(t, "device-b")
	f.exec(t, `INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		SELECT decode(md5('other-client-session'), 'hex'), account_id, issuer, 'other-client', 'other-subject', sid, idle_until, absolute_until
		FROM identity_sessions WHERE sid='device-a' LIMIT 1`)
	expect(t, f.api, notice(f.idp.SignLogout(t, map[string]any{"sid": "unrelated"})), 200)
	checkSession(t, peer, a)
	token := f.idp.SignLogout(t, map[string]any{"sub": nil})
	f.exec(t, "ALTER TABLE identity_sessions RENAME TO inaccessible")
	expect(t, peer, notice(token), 503)
	f.exec(t, "ALTER TABLE inaccessible RENAME TO identity_sessions")
	checkSession(t, peer, a)
	expect(t, peer, notice(token), 200)
	for _, api := range []http.Handler{f.api, peer} {
		expect(t, api, get(session, a), 401)
		expect(t, api, get(session, a2), 401)
		checkSession(t, api, b)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE client_id='other-client' AND sid='device-a'", 1)
	c := f.login(t, "device-c")
	expect(t, f.api, notice(token), 200)
	checkSession(t, peer, b)
	checkSession(t, peer, c)
}

func (s authSuite) testBackchannelRevokesConcurrentSameSIDRelogin(t *testing.T) {
	t.Run("same session", func(t *testing.T) { s.logoutDuringInsert(t, "device-a") })
	t.Run("new session", func(t *testing.T) { s.logoutDuringInsert(t, "device-b") })
}

func (s authSuite) logoutDuringInsert(t *testing.T, previousSID string) {
	f := s.setup(t)
	cfg := f.pool.Config()
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	remote := *f
	remote.pool = pool
	remote.api = remote.replica(t)
	original := remote.login(t, previousSID)
	f.exec(t, `CREATE FUNCTION pause_relogin() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 1);
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER pause_relogin BEFORE INSERT ON identity_sessions
			FOR EACH ROW EXECUTE FUNCTION pause_relogin();`)
	gate, err := f.pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Release()
	if _, err := gate.Exec(t.Context(), "SELECT pg_advisory_lock(hashtext(current_schema()), 1)"); err != nil {
		t.Fatal(err)
	}
	unlock := sync.OnceFunc(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = gate.Exec(cleanCtx, "SELECT pg_advisory_unlock(hashtext(current_schema()), 1)")
	})
	var (
		wg  sync.WaitGroup
		rel *httptest.ResponseRecorder
		rev *httptest.ResponseRecorder
	)
	defer func() {
		unlock()
		wg.Wait()
	}()
	location, binding := begin(t, f.api, original)
	callback := f.idp.Authorize(t, location, "employee", "device-a")
	logoutToken := f.idp.SignLogout(t, nil)
	wg.Go(func() {
		rel = send(f.api, get(callback, original, binding))
	})
	awaitLockWaiters(t, gate, "relogin trigger lock", 1, `SELECT count(*) FROM pg_locks
		WHERE locktype='advisory' AND NOT granted AND objsubid=2
		AND classid=(hashtext(current_schema())::bit(32)::bigint)::oid AND objid=1::oid`)
	wg.Go(func() {
		rev = send(remote.api, notice(logoutToken))
	})
	awaitLockWaiters(t, gate, "backchannel SID lock", 1, `SELECT count(*) FROM pg_locks waiter
		JOIN pg_locks holder ON waiter.locktype='advisory' AND holder.locktype='advisory'
			AND waiter.objsubid=1 AND holder.objsubid=1
			AND waiter.classid=holder.classid AND waiter.objid=holder.objid
			AND NOT waiter.granted AND holder.granted
		WHERE holder.pid IN (
			SELECT pid FROM pg_locks
			WHERE locktype='advisory' AND NOT granted AND objsubid=2
			AND classid=(hashtext(current_schema())::bit(32)::bigint)::oid AND objid=1::oid
		)`)
	unlock()
	wg.Wait()
	if rev.Code != 200 {
		t.Fatalf("back-channel logout returned %d, want 200", rev.Code)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	for _, api := range []http.Handler{f.api, remote.api} {
		expect(t, api, get(session, original), 401)
		if rel.Code == 303 {
			expect(t, api, get(session, cookie(t, rel, http.SameSiteStrictMode)), 401)
		}
	}
}

func (s authSuite) testAttemptExpiresDuringReplacement(t *testing.T) {
	f := s.setup(t)
	old := f.login(t, "previous")
	_, finish := f.blockedCallback(t, old, "SELECT FROM identity_sessions WHERE sid='previous' FOR UPDATE")
	f.idp.Advance(f.cfg.AttemptTTL)
	finish()
	checkSession(t, f.replica(t), old)
}

func (s authSuite) testDirectHandlerDeadline(t *testing.T) {
	f := s.setup(t)
	auth, err := browser.New(f.cfg, f.trust(t), f.pool, browser.Accounts{
		Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) { return uuid.Parse(account) },
	})
	if err != nil {
		t.Fatal(err)
	}
	api := auth.Handler(nil)
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	cb := f.idp.Callback(t, api, origin, "employee", "current")
	expect(t, api, cb.WithContext(ctx), http.StatusServiceUnavailable)
	response := expect(t, api, cb, http.StatusSeeOther)
	current := cookie(t, response, http.SameSiteStrictMode)
	expect(t, api, post(logout, current, "").WithContext(ctx), http.StatusServiceUnavailable)
	expect(t, api, f.idp.LogoutRequest(t, origin, "employee", "current").WithContext(ctx), http.StatusServiceUnavailable)
	checkSession(t, api, current)
	if w := send(auth.Handler(http.HandlerFunc(nil)), get("/missing", current)); w.Code != http.StatusNotFound {
		t.Fatalf("typed-nil protected handler returned %d, want 404", w.Code)
	}
	expect(t, api, f.idp.LogoutRequest(t, origin, "employee", "current"), http.StatusOK)
	expect(t, api, get(session, current), http.StatusUnauthorized)
}

func (s authSuite) testPendingLoginCancellation(t *testing.T) {
	t.Run("issuer_window", func(t *testing.T) {
		f := s.setup(t)
		f.cfg.AttemptTTL = 30 * time.Minute
		issuer := f.replica(t)
		start := expect(t, issuer, get("/auth/login"), http.StatusFound)
		for _, c := range start.Result().Cookies() {
			if c.Name == "__Host-authorization" {
				expect(t, f.api, post(logout, c, ""), http.StatusNoContent)
			}
		}
		f.count(t, "SELECT count(*) FROM identity_session_revocations WHERE expires_at > clock_timestamp()+interval '29 minutes'", 1)
	})
	t.Run("one_completion_per_login", func(t *testing.T) {
		f := s.setup(t)
		location, binding := begin(t, f.api)
		first := f.idp.Authorize(t, location, "employee", "first")
		second := f.idp.Authorize(t, location, "employee", "second")
		w := expect(t, f.api, get(first, binding), http.StatusSeeOther)
		current := cookie(t, w, http.SameSiteStrictMode)
		expect(t, f.api, post(logout, current, ""), http.StatusNoContent)
		expect(t, f.replica(t), get(second, binding), http.StatusForbidden)
		expect(t, f.api, get(session, current), http.StatusUnauthorized)
	})
	t.Run("committed_before_cookie_delivery", func(t *testing.T) {
		f := s.setup(t)
		location, binding := begin(t, f.api)
		cb := f.idp.Authorize(t, location, "employee", "pending")
		response := expect(t, f.api, get(cb, binding), http.StatusSeeOther)
		expect(t, f.replica(t), post(logout, binding, ""), http.StatusNoContent)
		expect(t, f.api, get(session, cookie(t, response, http.SameSiteStrictMode)), http.StatusUnauthorized)
	})
	for _, path := range []string{logout, sso, "/auth/login"} {
		t.Run(path, func(t *testing.T) {
			f := s.setup(t)
			peer := f.replica(t)
			old := f.login(t, "previous")
			binding, finish := f.blockedCallback(t, old, "LOCK TABLE employees IN ACCESS EXCLUSIVE MODE")
			if path == "/auth/login" {
				location, current := begin(t, peer, old, binding)
				finish()
				checkSession(t, peer, old)
				cb := f.idp.Authorize(t, location, "employee", "current")
				w := expect(t, peer, get(cb, current), http.StatusSeeOther)
				checkSession(t, f.api, cookie(t, w, http.SameSiteStrictMode))
				expect(t, peer, get(session, old), http.StatusUnauthorized)
				return
			}
			r := post(path, old, "")
			r.AddCookie(binding)
			want := http.StatusNoContent
			if path == sso {
				want = http.StatusSeeOther
			}
			expect(t, peer, r, want)
			finish()
			expect(t, peer, get(session, old), http.StatusUnauthorized)
			f.count(t, "SELECT count(*) FROM identity_sessions", 0)
		})
	}
}

func (s authSuite) testBackchannelBeforeSessionInsert(t *testing.T) {
	f := s.setup(t)
	peer := f.replica(t)
	other := f.login(t, "device-b")
	_, finish := f.blockedCallback(t, other, "LOCK TABLE employees IN ACCESS EXCLUSIVE MODE")
	expect(t, peer, notice(f.idp.SignLogout(t, map[string]any{"sid": "device-a"})), http.StatusOK)
	finish()
	checkSession(t, peer, other)
	checkSession(t, peer, f.login(t, "device-c"))
}

func (f *fixture) blockedCallback(t *testing.T, other *http.Cookie, lock string) (*http.Cookie, func()) {
	t.Helper()
	location, binding := begin(t, f.api, other)
	callback := f.idp.Authorize(t, location, "employee", "device-a")
	tx, err := f.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	release := sync.OnceFunc(func() {
		ctx, cancel := cleanupContext(t)
		defer cancel()
		if err := tx.Rollback(ctx); err != nil {
			t.Error(err)
		}
		wg.Wait()
	})
	t.Cleanup(release)
	if _, err := tx.Exec(t.Context(), lock); err != nil {
		t.Fatal(err)
	}
	var result *httptest.ResponseRecorder
	wg.Go(func() {
		result = send(f.api, get(callback, other, binding))
	})
	awaitLockWaiters(t, tx, "callback", 1, `SELECT count(*) FROM pg_locks
		WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`)
	return binding, func() {
		t.Helper()
		release()
		if result.Code != http.StatusForbidden || len(result.Result().Cookies()) != 0 {
			t.Fatalf("late callback returned %d, want 403 without cookie changes", result.Code)
		}
		f.count(t, "SELECT count(*) FROM identity_sessions WHERE sid='device-a'", 0)
	}
}

func (s authSuite) testBackchannelBodyTimeoutReturns408(t *testing.T) {
	f := s.setup(t)
	logs := oteltest.CaptureLogs(t)
	srv := httptest.NewTestServer(t, f.api)
	srv.Config.ReadTimeout = 150 * time.Millisecond
	srv.Start()

	conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "POST /auth/backchannel-logout HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 100\r\n\r\nlogout_token=partial"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("slow backchannel body returned %d, want 408 (%s)", resp.StatusCode, string(body))
	}
	if resp.Header.Get("Cache-Control") != "no-store" || resp.Header.Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("slow backchannel body lost privacy headers: %v", resp.Header)
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if json.Unmarshal(body, &problem) != nil || problem.Status != http.StatusRequestTimeout || problem.Code != "request_timeout" {
		t.Fatalf("unexpected 408 problem body %q", string(body))
	}
	if !slices.Contains(authEvents(t, logs.String()), authEvent{Action: "backchannel", Outcome: "timeout"}) {
		t.Fatalf("expected backchannel timeout event in logs: %s", logs.String())
	}
}

func (s authSuite) testLogoutRejectsAmbiguousCredentials(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	other := f.login(t, "device-b")
	for _, path := range []string{logout, sso} {
		t.Run(path, func(t *testing.T) {
			dup := post(path, c, "")
			dup.AddCookie(other)
			expect(t, f.api, dup, http.StatusUnauthorized)

			_, pending := begin(t, f.api)
			ambiguous := post(path, c, "")
			ambiguous.AddCookie(pending)
			ambiguous.AddCookie(pending)
			if w := expect(t, f.api, ambiguous, http.StatusUnauthorized); len(w.Result().Cookies()) != 0 {
				t.Fatal("ambiguous logout changed browser cookies")
			}

			overflow := post(path, c, "")
			overflow.Header.Add("Cookie", strings.Repeat("x=1; ", 2999)+"y=2")
			if w := expect(t, f.api, overflow, http.StatusUnauthorized); len(w.Result().Cookies()) != 0 {
				t.Fatal("unreadable cookie header changed browser cookies")
			}

			empty := post(path, &http.Cookie{Name: "__Host-session", Value: ""}, "")
			expect(t, f.api, empty, http.StatusUnauthorized)

			withAuth := post(path, c, "")
			withAuth.Header.Set("Authorization", "Bearer "+f.idp.Latest().Access)
			expect(t, f.api, withAuth, http.StatusUnauthorized)

			checkSession(t, f.api, c)
			checkSession(t, f.api, other)
		})
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 2)
}
