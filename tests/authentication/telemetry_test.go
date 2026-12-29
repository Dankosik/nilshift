//go:build integration

package authentication_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type commitTrace struct {
	holdReply func()
}

func (tr commitTrace) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if q.SQL == "commit" || (conn.PgConn().TxStatus() == 'I' && strings.HasPrefix(q.SQL, "DELETE FROM identity_sessions")) {
		tr.holdReply()
	}
	return ctx
}

func (commitTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (s authSuite) testBrowserReportsUnknownCommit(t *testing.T) {
	for _, action := range []string{"callback", "backchannel", "login", "logout", "cookie_only_logout"} {
		t.Run(action, func(t *testing.T) {
			spans := oteltest.RecordSpans(t)
			logs := captureLogs(t)
			f := s.setup(t)
			c := f.login(t, "device-a")
			gate := s.cluster.Gate(t, "postgres")
			addr, err := netip.ParseAddrPort(gate.Config.Address)
			if err != nil {
				t.Fatal(err)
			}
			cfg := f.pool.Config()
			cfg.ConnConfig.Port = addr.Port()
			cfg.ConnConfig.Tracer = commitTrace{holdReply: gate.Hold}
			if action == "cookie_only_logout" {
				cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
			}
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			peer := *f
			peer.pool = pool
			api := peer.replica(t)

			var r, pending *http.Request
			switch action {
			case "callback":
				location, binding := begin(t, api, c)
				callback := f.idp.Authorize(t, location, "employee", "device-b")
				r = get(callback, c, binding)
			case "backchannel":
				r = notice(f.idp.SignLogout(t, map[string]any{"sid": "device-a"}))
			case "cookie_only_logout":
				r = post(logout, c, "")
			case "login", "logout":
				location, binding := begin(t, api, c)
				pending = get(f.idp.Authorize(t, location, "employee", "device-b"), c, binding)
				if action == "login" {
					r = get("/auth/login", c, binding)
				} else {
					r = post(logout, c, "")
					r.AddCookie(binding)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var wg sync.WaitGroup
			defer func() {
				gate.Drop()
				wg.Wait()
			}()
			var status, cookies int
			wg.Go(func() {
				w := send(api, r.WithContext(ctx))
				status, cookies = w.Code, len(w.Result().Cookies())
			})
			gate.Wait(t)
			switch action {
			case "callback":
				f.count(t, "SELECT count(*) FROM identity_sessions WHERE sid='device-b'", 1)
			case "backchannel":
				f.count(t, "SELECT count(*) FROM identity_session_revocations WHERE sid='device-a'", 1)
				cancel()
			case "cookie_only_logout":
				f.count(t, "SELECT count(*) FROM identity_sessions", 0)
			}
			gate.Drop()
			wg.Wait()
			want := http.StatusServiceUnavailable
			if action == "backchannel" {
				want = 499
			}
			if cookies != 0 || status != want {
				t.Fatalf("after unconfirmed commit, status=%d cookies=%d", status, cookies)
			}
			if pending != nil {
				expect(t, f.api, pending, http.StatusForbidden)
			}
			if action == "login" {
				checkSession(t, f.api, c)
			} else {
				expect(t, f.api, get(session, c), http.StatusUnauthorized)
			}
			var spanID string
			for _, sp := range spans.Ended() {
				for _, e := range sp.Events() {
					if e.Name == "browser authentication" && slices.ContainsFunc(e.Attributes, func(a attribute.KeyValue) bool {
						return a.Key == "outcome" && a.Value.AsString() == "outcome_unknown"
					}) {
						if sp.Status().Code != codes.Error {
							t.Fatal("an unknown commit did not mark the span as failed")
						}
						spanID = sp.SpanContext().SpanID().String()
					}
				}
			}
			if spanID == "" {
				t.Fatal("no authentication span event for the unknown commit")
			}
			authAction := action
			if action == "cookie_only_logout" {
				authAction = "logout"
			}
			for line := range strings.Lines(logs.String()) {
				if strings.Contains(line, `"span_id":"`+spanID+`"`) && strings.Contains(line, `"msg":"browser authentication"`) &&
					strings.Contains(line, `"action":"`+authAction+`"`) && strings.Contains(line, `"outcome":"outcome_unknown"`) {
					return
				}
			}
			t.Fatal("no request-correlated authentication log for the unknown commit")
		})
	}
}

func (s authSuite) testCallbackPreservesAccountFailureOnCancel(t *testing.T) {
	f := s.setup(t)
	for _, tc := range []struct {
		name, outcome string
		err           error
		status        int
	}{
		{"unknown_commit", "outcome_unknown", errors.Join(postgres.ErrCommitUnknown, context.Canceled), 499},
		{"independent_error", "unavailable", errors.New("account-storage-canary"), http.StatusServiceUnavailable},
		{"cooperative_cancel", "", context.Canceled, 499},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			auth, err := browser.New(f.cfg, f.trust(t), f.pool, browser.Accounts{
				OnLogin: func(context.Context, *pgxpool.Pool, browser.Identity) error {
					cancel()
					return tc.err
				},
				Lookup: func(context.Context, *pgxpool.Pool, browser.Identity) (uuid.UUID, error) {
					t.Error("account lookup continued after failed login")
					return uuid.Nil(), browser.ErrForbidden
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			api := auth.Handler(nil)
			loc, binding := begin(t, api)
			cb := f.idp.Authorize(t, loc, "employee", "device-a")
			w := expect(t, api, get(cb, binding).WithContext(ctx), tc.status)
			if len(w.Result().Cookies()) != 0 {
				t.Fatal("failed account operation changed browser cookies")
			}
			output := logs.String()
			if tc.outcome == "" {
				if strings.Contains(output, `"action":"account"`) {
					t.Fatal("cooperative cancellation logged an account failure")
				}
			} else if !strings.Contains(output, `"action":"account","outcome":"`+tc.outcome+`"`) {
				t.Fatalf("expected the account failure outcome %q", tc.outcome)
			}
			if strings.Contains(output+w.Body.String(), "account-storage-canary") {
				t.Fatal("raw account error exposed")
			}
		})
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
}

func (s authSuite) testBrowserCountsJWKSFailures(t *testing.T) {
	for _, action := range []string{"id_token", "access_token", "backchannel"} {
		t.Run(action, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			logs := captureLogs(t)
			var jwksDown atomic.Bool
			var differentKeyAccess atomic.Pointer[string]
			idp := providerProxy(t, func(w http.ResponseWriter, r *http.Request, idp *identitytest.Provider) {
				if r.URL.Path == "/realms/test/protocol/openid-connect/certs" && jwksDown.Load() {
					if action == "id_token" {
						<-r.Context().Done()
						return
					}
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if r.URL.Path == "/realms/test/protocol/openid-connect/token" {
					if access := differentKeyAccess.Load(); access != nil {
						rewriteTokenReply(w, r, idp, func(tokens *identitytest.Tokens) { tokens.Access = *access })
						return
					}
				}
				idp.ServeHTTP(w, r)
			})
			f := s.setupProvider(t, idp)
			c := f.login(t, "device-a")
			if action == "access_token" {
				signer := identitytest.New(t, f.cfg.ClientID, f.cfg.Audience, f.cfg.Scope)
				signer.Issuer = idp.Issuer
				signer.UseECDSAKey(t)
				access := signer.Access(t, "employee", "device-b", f.cfg.Audience)
				differentKeyAccess.Store(&access)
			} else {
				idp.UseECDSAKey(t)
			}
			jwksDown.Store(true)
			idp.Advance(2 * time.Second)
			if action == "backchannel" {
				expect(t, f.api, notice(idp.SignLogout(t, nil)), http.StatusServiceUnavailable)
			} else {
				loc, binding := begin(t, f.api)
				cb := idp.Authorize(t, loc, "employee", "device-b")
				expect(t, f.api, get(cb, binding), http.StatusServiceUnavailable)
			}
			if !strings.Contains(logs.String(), `"action":"`+action+`","outcome":"unavailable"`) {
				t.Fatalf("expected JWKS outage at %s verification", action)
			}
			f.count(t, "SELECT count(*) FROM identity_sessions", 1)
			checkSession(t, f.api, c)
			jwksDown.Store(false)
			differentKeyAccess.Store(nil)
			idp.Advance(2 * time.Second)
			expect(t, f.api, notice(idp.SignLogout(t, map[string]any{"nonce": "unexpected"})), http.StatusBadRequest)
			expect(t, f.api, notice(idp.SignLogout(t, nil)), http.StatusOK)
			expect(t, f.api, get(session, c), http.StatusUnauthorized)
			checkSession(t, f.api, f.login(t, "recovered"))

			metrics := oteltest.CollectMetrics(t, reader)
			points := oteltest.IntSumPoints(t, metrics, "auth_source_errors_total")
			if len(points) != 1 || points[0].Value != 1 {
				t.Fatalf("expected exactly one auth source error, got %v", points)
			}
			attrs := points[0].Attributes.ToSlice()
			want := "source_unavailable"
			if action == "id_token" {
				want = "source_timeout"
			}
			if len(attrs) != 1 || attrs[0].Key != "access.reason" || attrs[0].Value.AsString() != want {
				t.Fatalf("unexpected auth source error labels %v", attrs)
			}
		})
	}
}

func (s authSuite) testBrowserTelemetryDistinguishesDenialOutageAndRecovery(t *testing.T) {
	spans := oteltest.RecordSpans(t)
	metricReader := oteltest.RecordMetrics(t)
	f := s.setup(t)
	logs := captureLogs(t)

	var observed strings.Builder
	checkError := func(r *http.Request, status int) {
		t.Helper()
		w := expect(t, f.api, r, status)
		fmt.Fprint(&observed, w.Header(), w.Body.String())
	}
	location, binding := begin(t, f.api)
	callback := f.idp.Authorize(t, location, "employee", "sid-canary")
	w := expect(t, f.api, get(callback, binding), 303)
	fmt.Fprint(&observed, w.Header().Get("Location"), w.Body.String())
	c := cookie(t, w, http.SameSiteStrictMode)
	pair := f.idp.Latest()
	checkSession(t, f.api, c)
	r := get(session, c)
	r.Header.Set("Authorization", "Bearer "+pair.Access)
	checkError(r, 401)
	badCSRF := post(confirm, c, `{"value":"body-canary"}`)
	badCSRF.Header.Del("Origin")
	badCSRF.Header.Del("Sec-Fetch-Site")
	checkError(badCSRF, 403)
	logoutToken := f.idp.SignLogout(t, map[string]any{"nonce": "nonce-canary", "jti": "jti-canary"})
	checkError(notice(logoutToken), 400)
	f.exec(t, "ALTER TABLE identity_sessions RENAME TO sessions_offline")
	checkError(get(session, c), 503)
	f.exec(t, "ALTER TABLE sessions_offline RENAME TO identity_sessions")
	checkSession(t, f.api, c)
	expect(t, f.api, post(logout, c, ""), 204)
	observed.WriteString(logs.String())
	var logged, traced []authEvent
	for line := range strings.Lines(logs.String()) {
		var entry struct {
			Msg     string `json:"msg"`
			Action  string `json:"action"`
			Outcome string `json:"outcome"`
		}
		if json.Unmarshal([]byte(line), &entry) != nil {
			t.Fatal("invalid structured log entry")
		}
		if entry.Msg == "browser authentication" {
			logged = append(logged, authEvent{Action: entry.Action, Outcome: entry.Outcome})
		}
	}
	for _, sp := range spans.Ended() {
		fmt.Fprint(&observed, sp.Name(), sp.Attributes(), sp.Status(), sp.Events(), sp.Links())
		for _, e := range sp.Events() {
			if e.Name != "browser authentication" {
				continue
			}
			fields := map[string]string{}
			for _, attr := range e.Attributes {
				fields[string(attr.Key)] = attr.Value.AsString()
			}
			traced = append(traced, authEvent{Action: fields["action"], Outcome: fields["outcome"]})
		}
	}
	collected := oteltest.CollectMetrics(t, metricReader)
	httpMetrics := map[string]uint64{}
	for _, dp := range oteltest.HistogramPoints(t, collected, "http.server.request.duration") {
		var route, status, errType string
		for _, attr := range dp.Attributes.ToSlice() {
			fmt.Fprintf(&observed, "%s=%s ", attr.Key, attr.Value.String())
			switch attr.Key {
			case "http.route":
				route = attr.Value.AsString()
			case "http.response.status_code":
				status = strconv.FormatInt(attr.Value.AsInt64(), 10)
			case "error.type":
				errType = attr.Value.AsString()
			}
		}
		httpMetrics[route+"|"+status+"|"+errType] += dp.Count
	}
	for _, wantMetric := range []string{
		session + "|401|unauthorized",
		"|403|forbidden",
		"/auth/backchannel-logout|400|invalid_request",
		session + "|503|dependency_unavailable",
		session + "|200|",
		logout + "|204|",
	} {
		if httpMetrics[wantMetric] == 0 {
			t.Fatalf("missing expected HTTP metric %s (got %v)", wantMetric, httpMetrics)
		}
	}
	q := parse(t, callback).Query()
	for _, private := range []string{
		identitytest.Secret, "-canary", account, "employee", binding.Value, c.Value,
		pair.Access, pair.ID, logoutToken, parse(t, location).Query().Get("nonce"),
		q.Get("state"), q.Get("code"),
	} {
		if private == "" || strings.Contains(observed.String(), private) {
			t.Fatal("authentication material exposed in diagnostics, client errors or return URL")
		}
	}
	want := []authEvent{
		{Action: "login", Outcome: "started"},
		{Action: "callback", Outcome: "accepted"},
		{Action: "session", Outcome: "accepted"},
		{Action: "session", Outcome: "denied"},
		{Action: "csrf", Outcome: "denied"},
		{Action: "backchannel", Outcome: "denied"},
		{Action: "session", Outcome: "unavailable"},
		{Action: "session", Outcome: "accepted"},
		{Action: "logout", Outcome: "accepted"},
	}
	if !slices.Equal(logged, want) || !slices.Equal(traced, want) {
		t.Fatalf("missing authentication outcomes in logs or traces (got %v and %v, want %v)", logged, traced, want)
	}
}
