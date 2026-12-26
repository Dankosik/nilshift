//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
)

func (site *invitationSite) serveProfile(t *testing.T, mount bearerapi.Mount[app.Config]) *httptest.Server {
	t.Helper()
	trust, err := identity.NewTrust(identity.Config{
		Issuer: site.issuer.Issuer, Roots: site.issuer.Roots, Now: site.issuer.Now,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 65536,
	})
	check(t, err)
	t.Cleanup(trust.Close)
	auth, err := identity.Bearer(trust, identity.Profile{ClientID: "team-web", Audience: "team-api"}, app.Options().Scope)
	check(t, err)
	cfg := service.Server{ShutdownWaitMillis: 4000, ListenOn: "127.0.0.1:8080", MaxConcurrent: 4, MaxBytes: 4096, TimeoutMillis: 2000}
	mux := http.NewServeMux()
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		checks, err := mount(mux, site.App, app.Config{Server: cfg, TeamID: site.team}, extra)
		if err != nil {
			return err
		}
		if err := checks.Schema(t.Context()); err != nil {
			return err
		}
		return checks.Access(t.Context())
	})
	t.Cleanup(resources.Close)
	check(t, err)
	check(t, resources.CheckAccess(t.Context()))
	server, err := web.NewWithAuth(t.Context(), cfg, mux, auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil })
	check(t, err)
	api := httptest.NewTestServer(t, server)
	api.Start()
	return api
}

func (site *invitationSite) serveMail(t *testing.T, disabled bool) *httptest.Server {
	t.Helper()
	return site.serveProfile(t, func(mux *http.ServeMux, pool *pgxpool.Pool, c app.Config, extra *proc.Scope) (bearerapi.Checks, error) {
		cfg := app.MailConfig{Config: c}
		check(t, cfg.ResendDisabled.Encode(disabled))
		return mailapi.Mount()(mux, pool, cfg, extra)
	})
}

func TestResendRequiresLocalMail(t *testing.T) {
	for _, profile := range []string{"base", "events"} {
		t.Run(profile, func(t *testing.T) {
			var site *invitationSite
			mount := app.Mount(svc.NoDelivery)
			if profile == "events" {
				cluster := pgtest.Start(t)
				provisionDelivery(t, cluster, "../events")
				site = seedSite(t, openDB(t, cluster))
				mount = app.Mount(svc.WithDelivery(producer.Attach))
			} else {
				site = newSite(t)
			}
			api := site.serveProfile(t, mount)
			id := create(t, api, site.signed(t, post(t, api, payload), "admin"))
			r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
			send(t, api, site.signed(t, r, "admin"), 404, "not_found")
			site.count(t, 1)
		})
	}
}

func TestResendHTTP(t *testing.T) {
	site := newMailSite(t)
	api := site.serveMail(t, false)
	id := create(t, api, site.signed(t, post(t, api, payload), "admin"))
	path := collection + "/" + id + "/resends"
	resend := func(target, body string) *http.Request {
		r := request(t, api, http.MethodPost, target, body)
		r.Header.Del("Content-Type")
		return site.signed(t, r, "admin")
	}
	bad := resend(collection+"/invalid/resends", "{")
	bad.Header.Del("Idempotency-Key")
	bad.Header.Del("Authorization")
	send(t, api, bad, 401, "unauthorized")
	bad = resend(collection+"/invalid/resends", "{")
	bad.Header.Del("Idempotency-Key")
	bad.Header.Set("Authorization", "Bearer "+site.issuer.SignAccess(t, map[string]any{"sub": "admin", "scope": "invitations.get"}))
	send(t, api, bad, 403, "forbidden")
	send(t, api, resend(path, "{}"), 400, "invalid_request")
	send(t, api, resend(path+"?other=true", ""), 400, "invalid_request")
	send(t, api, resend(collection+"/"+strings.ToUpper(missingID)+"/resends", ""), 400, "invalid_request")
	bad = resend(path, "")
	bad.Header.Set("Idempotency-Key", strings.Trim(key, `"`))
	send(t, api, bad, 400, "invalid_request")
	bad.Header.Add("Idempotency-Key", key)
	send(t, api, bad, 400, "invalid_request")
	site.count(t, 1)

	lost := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		api.Config.Handler.ServeHTTP(httptest.NewRecorder(), r)
		panic(http.ErrAbortHandler)
	}))
	lost.Start()
	dropped := site.signed(t, request(t, lost, http.MethodPost, path, ""), "admin")
	if resp, err := lost.Client().Do(dropped); err == nil {
		resp.Body.Close()
		t.Fatal("expected a lost response")
	}
	var requestID string
	check(t, site.Admin.QueryRow(t.Context(), `SELECT response->>'request_id' FROM app.request_receipt
		WHERE operation='invitations.resend' AND http_status=202`).Scan(&requestID))
	replay := send(t, api, resend(path, ""), 202, "")
	var accepted struct {
		RequestID    string `json:"request_id"`
		InvitationID string `json:"invitation_id"`
	}
	check(t, json.Unmarshal(replay.body, &accepted, json.RejectUnknownMembers(true)))
	if accepted.RequestID != requestID || accepted.InvitationID != id || replay.header.Get("Location") != collection+"/"+id {
		t.Fatalf("replayed a different acceptance: %s %v", replay.body, replay.header)
	}
	again := resend(path, "")
	again.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	send(t, api, again, 429, "rate_limited")
	other := collection + "/" + missingID + "/resends"
	send(t, api, resend(other, ""), 422, "idempotency_payload_mismatch").hides(t, id)
	site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
	send(t, api, resend(other, ""), 403, "forbidden").hides(t, requestID)
	send(t, api, resend(path, ""), 403, "forbidden").hides(t, requestID)
	var intact bool
	check(t, site.Admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.request_receipt)=2
		AND (SELECT count(*) FROM app.river_job)=2 AND count(*)=2 FROM app.mail_deliveries WHERE source_id=$1`, id).Scan(&intact))
	if !intact {
		t.Fatal("expected only the first email and one resend")
	}
}

func TestResendDisabled(t *testing.T) {
	site := newMailSite(t)
	api := site.serveMail(t, true)
	id := create(t, api, site.signed(t, post(t, api, payload), "admin"))
	var requestedAt time.Time
	check(t, site.Admin.QueryRow(t.Context(), `INSERT INTO app.invitation_resends (invitation_id)
		VALUES ($1) RETURNING requested_at`, id).Scan(&requestedAt))
	logs := captureLogs(t)
	deny := func(wantCause string) {
		t.Helper()
		reader := oteltest.RecordMetrics(t)
		r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
		send(t, api, site.signed(t, r, "admin"), 403, "forbidden").hides(t, id)
		site.count(t, 1)
		var got time.Time
		check(t, site.Admin.QueryRow(t.Context(), "SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1", id).Scan(&got))
		if !got.Equal(requestedAt) {
			t.Fatalf("refusal moved the resend slot from %v to %v", requestedAt, got)
		}
		metrics := oteltest.CollectMetrics(t, reader)
		causes := map[string]int64{}
		for _, point := range oteltest.IntSumPoints(t, metrics, "db_operations_total") {
			if outcome, _ := point.Attributes.Value("db.outcome"); outcome.AsString() == "denied" {
				cause, _ := point.Attributes.Value("db.cause")
				causes[cause.AsString()] += point.Value
			}
		}
		if !maps.Equal(causes, map[string]int64{wantCause: 1}) {
			t.Fatalf("resend denial causes = %v, want %s once", causes, wantCause)
		}
		points := oteltest.IntSumPoints(t, metrics, "idempotency_outcomes_total")
		if len(points) != 1 || points[0].Value != 1 {
			t.Fatalf("expected one outcome per refusal, got %v", points)
		}
		if outcome, _ := points[0].Attributes.Value("op_outcome"); outcome.AsString() != "denied" {
			t.Fatalf("resend outcome = %v", outcome)
		}
	}
	deny("resend_disabled")
	site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
	deny("denied")
	api.Close()
	signals := logs.String()
	for _, private := range []string{site.account, site.team, id, email, strings.Trim(key, `"`)} {
		if strings.Contains(signals, private) {
			t.Fatal("private data in resend diagnostics")
		}
	}
}
