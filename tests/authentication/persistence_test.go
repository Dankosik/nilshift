//go:build integration

package authentication_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity/browser"
)

func (s authSuite) testStoredSessionsContainNoOAuthTokens(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	pair := f.idp.Latest()
	for _, secret := range []string{c.Value, pair.ID, pair.Access} {
		var leaked bool
		err := f.pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM identity_sessions s
			WHERE position($1::text IN row_to_json(s)::text)>0
			   OR position(convert_to($1,'UTF8') IN cookie_hash)>0)`, secret).Scan(&leaked)
		if err != nil || secret == "" || leaked {
			t.Fatalf("stored session check failed (%T)", err)
		}
	}
}

func (s authSuite) testSessionSurvivesIDPOutageAndRevokesOnBackchannelLogout(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	checkSession(t, f.api, c)

	f.idp.Down(true)
	f.idp.Advance(10 * time.Minute)
	checkSession(t, f.api, c)
	expect(t, f.api, post(confirm, c, `{"value":42}`), http.StatusOK)
	expect(t, f.api, get("/readyz"), http.StatusOK)

	f.idp.Down(false)
	f.idp.Advance(time.Second)
	expect(t, f.api, notice(f.idp.SignLogout(t, map[string]any{"sid": "device-a"})), http.StatusOK)
	expect(t, f.api, get(session, c), http.StatusUnauthorized)
	expect(t, f.api, post(confirm, c, `{"value":43}`), http.StatusUnauthorized)
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
}

func (s authSuite) testIdleAndAbsoluteExpiryAndSelectiveCleanup(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "idle")
	f.exec(t, `UPDATE identity_sessions SET idle_until=statement_timestamp()+interval '10 seconds',
		absolute_until=statement_timestamp()+interval '60 seconds'`)
	for range 2 {
		checkSession(t, f.api, c)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE absolute_until-idle_until=interval '50 seconds'", 1)
	f.exec(t, "UPDATE identity_sessions SET idle_until=clock_timestamp()-interval '1 hour'")
	expect(t, f.api, get(session, c), 401)
	expect(t, f.api, post(confirm, c, `{"value":5}`), http.StatusUnauthorized)
	active := f.login(t, "active")
	f.exec(t, `UPDATE identity_sessions SET idle_until=statement_timestamp()+interval '10 seconds',
		absolute_until=statement_timestamp()+interval '60 seconds' WHERE sid='active'`)
	checkSession(t, f.api, active)
	expect(t, f.api, post(confirm, active, `{"value":5}`), 200)
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE sid='active' AND idle_until=absolute_until AND absolute_until<clock_timestamp()+interval '61 seconds'", 1)
	f.exec(t, "UPDATE identity_sessions SET absolute_until=clock_timestamp()-interval '1 second' WHERE sid='active'")
	expect(t, f.api, get(session, active), 401)
	expect(t, f.api, post(confirm, active, `{"value":5}`), http.StatusUnauthorized)
	live := f.login(t, "live")
	f.exec(t, `INSERT INTO identity_session_revocations (issuer, client_id, sid, expires_at)
		VALUES ($1, $2, 'recent', statement_timestamp() + interval '1 hour')`, f.idp.Issuer, f.cfg.ClientID)
	f.exec(t, `INSERT INTO identity_session_revocations (issuer, client_id, sid, expires_at)
		SELECT $1, $2, n::text, statement_timestamp() - interval '1 minute' FROM generate_series(1,1001) n`,
		f.idp.Issuer, f.cfg.ClientID)
	f.count(t, "SELECT count(*) FROM identity_sessions", 3)
	invalid, err := browser.RunSessionCleanup(t.Context(), f.pool, live.Value, time.Second)
	if err == nil || invalid.Mode != "invalid" || invalid.Outcome != "error" {
		t.Fatal("invalid cleanup mode did not fail closed")
	}
	if got, err := browser.RunSessionCleanup(t.Context(), f.pool, "execute", 0); err == nil || got.Outcome != "error" {
		t.Fatal("cleanup without a budget did not fail closed")
	}
	off, err := browser.RunSessionCleanup(t.Context(), nil, "off", 0)
	if err != nil || off.Outcome != "skipped" || off.EligibleCount != nil || !off.LastSuccessAt.IsZero() {
		t.Fatalf("disabled cleanup = %+v, %v", off, err)
	}
	preview, err := browser.RunSessionCleanup(t.Context(), f.pool, "preview", time.Second)
	if err != nil || preview.Outcome != "ok" || preview.EligibleCount == nil || *preview.EligibleCount != 2 ||
		preview.OldestEligibleSeconds == nil || *preview.OldestEligibleSeconds < 3600 || *preview.OldestEligibleSeconds > 3660 ||
		preview.ConfirmedDeletedCount != nil || !preview.LastSuccessAt.IsZero() {
		t.Fatalf("preview = %+v, %v", preview, err)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 3)
	result, err := browser.RunSessionCleanup(t.Context(), f.pool, "execute", time.Second)
	if err != nil || result.Mode != "execute" || result.Outcome != "ok" || result.ConfirmedDeletedCount == nil ||
		*result.ConfirmedDeletedCount != 2 || result.LastSuccessAt.IsZero() || result.DurationSeconds <= 0 {
		t.Fatalf("cleanup = %+v, %v", result, err)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	f.count(t, "SELECT count(*) FROM identity_session_revocations", 4)
	f.count(t, "SELECT count(*) FROM identity_session_revocations WHERE expires_at <= statement_timestamp()", 0)
	f.count(t, "SELECT count(*) FROM identity_session_revocations WHERE sid='recent'", 1)
	checkSession(t, f.api, live)
	expect(t, f.api, post(confirm, live, `{"value":6}`), http.StatusOK)
	report, err := json.Marshal([]browser.SessionCleanupResult{invalid, off, preview, result})
	if err != nil || !bytes.Contains(report, []byte(`"eligible_count":2`)) || !bytes.Contains(report, []byte(`"deleted_count":2`)) {
		t.Fatal("cleanup report missing confirmed aggregate counts")
	}
	for _, cookie := range []*http.Cookie{c, active, live} {
		hash := sha256.Sum256([]byte(cookie.Value))
		if bytes.Contains(report, []byte(cookie.Value)) || bytes.Contains(report, []byte(hex.EncodeToString(hash[:]))) ||
			bytes.Contains(report, []byte(base64.StdEncoding.EncodeToString(hash[:]))) {
			t.Fatal("session credential or hash exposed in cleanup report")
		}
	}
	preview, err = browser.RunSessionCleanup(t.Context(), f.pool, "preview", time.Second)
	if err != nil || preview.EligibleCount == nil || *preview.EligibleCount != 0 || preview.OldestEligibleSeconds != nil {
		t.Fatalf("empty preview = %+v, %v", preview, err)
	}
}

func (s authSuite) testLocalLogoutSurvivesUnavailableProviderAndStoreRecovery(t *testing.T) {
	f := s.setup(t)
	peer := f.replica(t)
	c := f.login(t, "device-a")
	checkSession(t, peer, c)
	f.exec(t, "ALTER TABLE identity_sessions RENAME TO inaccessible")
	expect(t, f.api, post(logout, nil, ""), http.StatusNoContent)
	expect(t, f.api, post(logout, c, ""), 503)
	expect(t, f.api, get("/readyz"), 503)
	f.exec(t, "ALTER TABLE inaccessible RENAME TO identity_sessions")
	expect(t, f.api, get("/readyz"), 200)
	checkSession(t, peer, c)
	f.idp.Down(true)
	f.idp.Advance(2 * time.Minute)
	checkSession(t, f.api, c)
	expect(t, f.api, get("/readyz"), 200)
	w := expect(t, peer, post(logout, c, ""), 204)
	cleared := false
	for _, v := range w.Result().Cookies() {
		if v.Name == c.Name && v.Value == "" && v.MaxAge < 0 && v.SameSite == http.SameSiteStrictMode {
			cleared = true
		}
	}
	if !cleared {
		t.Fatal("expected a deleted session cookie")
	}
	for _, api := range []http.Handler{f.api, peer} {
		expect(t, api, get(session, c), 401)
		expect(t, api, post(logout, c, ""), 204)
	}
	f.idp.Down(false)
	f.idp.Advance(time.Second)
	expect(t, peer, get(session, c), 401)
	expect(t, peer, post(logout, nil, ""), 204)
	checkSession(t, peer, f.login(t, "device-b"))
}

func (s authSuite) testFailedReplacementPreservesSession(t *testing.T) {
	f := s.setup(t)
	old := f.login(t, "device-a")
	location, binding := begin(t, f.api, old)
	callback := f.idp.Authorize(t, location, "employee", "device-b")
	f.exec(t, "ALTER TABLE identity_sessions ADD CHECK (sid <> 'device-b')")
	expect(t, f.api, get(callback, old, binding), http.StatusServiceUnavailable)
	checkSession(t, f.api, old)
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
}

func (s authSuite) testLoginSucceedsAfterPriorSessionPrunedOrRevoked(t *testing.T) {
	for _, cause := range []string{"expired-pruned", "already-logged-out", "backchannel-revoked", "other-client"} {
		t.Run(cause, func(t *testing.T) {
			f := s.setup(t)
			old := f.login(t, "device-a")
			switch cause {
			case "expired-pruned":
				f.exec(t, "UPDATE identity_sessions SET idle_until=clock_timestamp()-interval '1 second'")
				expect(t, f.api, get(session, old), 401)
			case "already-logged-out":
				expect(t, f.api, post(logout, old, ""), 204)
				expect(t, f.api, get(session, old), 401)
			case "other-client":
				f.exec(t, "UPDATE identity_sessions SET client_id='other-client'")
				expect(t, f.api, get(session, old), 401)
			}
			location, binding := begin(t, f.api, old)
			callback := f.idp.Authorize(t, location, "employee", "device-b")
			switch cause {
			case "expired-pruned":
				result, err := browser.RunSessionCleanup(t.Context(), f.pool, "execute", 5*time.Second)
				if err != nil || result.ConfirmedDeletedCount == nil || *result.ConfirmedDeletedCount != 1 {
					t.Fatalf("cleanup of previous session = %+v, %v", result, err)
				}
			case "backchannel-revoked":
				expect(t, f.api, notice(f.idp.SignLogout(t, map[string]any{"sid": "device-a"})), 200)
			}
			w := expect(t, f.api, get(callback, old, binding), 303)
			fresh := cookie(t, w, http.SameSiteStrictMode)
			if fresh.Value == old.Value {
				t.Fatal("reused previous session cookie")
			}
			checkSession(t, f.replica(t), fresh)
		})
	}
}
