//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/webtest"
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

type resendState struct {
	receipts, deliveries, jobs []string
	requestedAt                time.Time
}

func (site *invitationSite) observeResend(t *testing.T, id, operationKey string, body []byte) resendState {
	t.Helper()
	var state resendState
	var linked bool
	check(t, site.Admin.QueryRow(t.Context(), `SELECT
		ARRAY(SELECT to_jsonb(r)::text FROM app.request_receipt r ORDER BY operation, idempotency_key),
		ARRAY(SELECT to_jsonb(d)::text FROM app.mail_deliveries d ORDER BY delivery_id),
		ARRAY(SELECT to_jsonb(j)::text FROM app.river_job j ORDER BY id),
		(SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1),
		NOT EXISTS (SELECT FROM app.mail_deliveries WHERE source_id<>$1)
		AND EXISTS (SELECT FROM app.request_receipt r
			JOIN app.mail_deliveries d ON d.delivery_key='invitation:resend:' || (r.response->>'request_id')
			JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE r.operation='invitations.resend' AND r.idempotency_key=$2 AND r.http_status=202 AND r.response=$3::jsonb
			AND d.source_id=$1 AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail'
			AND j.state='available' AND j.attempt=0)`, id, strings.Trim(operationKey, `"`), body).
		Scan(&state.receipts, &state.deliveries, &state.jobs, &state.requestedAt, &linked))
	if !linked {
		t.Fatal("expected only this invitation's deliveries and a pending mail job for the accepted resend")
	}
	return state
}

func (s resendState) requireSame(t *testing.T, after resendState) {
	t.Helper()
	if !s.requestedAt.Equal(after.requestedAt) {
		t.Error("resend moved the quota window")
	}
	if !slices.Equal(s.receipts, after.receipts) {
		t.Errorf("receipts changed (%d to %d rows)", len(s.receipts), len(after.receipts))
	}
	if !slices.Equal(s.deliveries, after.deliveries) {
		t.Errorf("deliveries changed (%d to %d rows)", len(s.deliveries), len(after.deliveries))
	}
	if !slices.Equal(s.jobs, after.jobs) {
		t.Errorf("jobs changed (%d to %d rows)", len(s.jobs), len(after.jobs))
	}
}

func (s resendState) requireAdditionalResend(t *testing.T, after resendState) {
	t.Helper()
	if !after.requestedAt.After(s.requestedAt) {
		t.Fatal("new resend did not claim a fresh quota window")
	}
	oneMore := func(name string, before, now []string) {
		t.Helper()
		if len(now) != len(before)+1 {
			t.Fatalf("%s changed from %d to %d rows, want one additional row", name, len(before), len(now))
		}
		for _, row := range before {
			if !slices.Contains(now, row) {
				t.Fatalf("new resend replaced an existing row in %s", name)
			}
		}
	}
	oneMore("receipts", s.receipts, after.receipts)
	oneMore("deliveries", s.deliveries, after.deliveries)
	oneMore("jobs", s.jobs, after.jobs)
}

func TestResendHTTP(t *testing.T) {
	site := newMailSite(t)
	api := site.serveProfile(t, mailapi.Mount())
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

	lost, err := webtest.LoseReply(api.Config.Handler, resend(path, ""))
	check(t, err)
	if lost.StatusCode != http.StatusAccepted {
		t.Fatalf("invalid resend acceptance before disconnect (HTTP %d)", lost.StatusCode)
	}
	acceptance := func(h http.Header, body []byte) string {
		t.Helper()
		var accepted struct {
			RequestID    string `json:"request_id"`
			InvitationID string `json:"invitation_id"`
		}
		if !slices.Equal(h.Values("Location"), []string{collection + "/" + id}) ||
			json.Unmarshal(body, &accepted, json.RejectUnknownMembers(true)) != nil || !strict.ValidUUID(accepted.RequestID) || accepted.InvitationID != id {
			t.Fatal("invalid resend acceptance or Location")
		}
		return accepted.RequestID
	}
	requestID := acceptance(lost.Header, lost.Body)
	first := site.observeResend(t, id, key, lost.Body)
	if len(first.receipts) != 2 || len(first.deliveries) != 2 || len(first.jobs) != 2 {
		t.Fatal("expected create and one resend")
	}
	requestWithKey := func(k string) *http.Request {
		r := resend(path, "")
		r.Header.Set("Idempotency-Key", k)
		return r
	}
	requireReplay := func(k string, body []byte, before resendState) {
		t.Helper()
		replay := send(t, api, requestWithKey(k), 202, "")
		if !bytes.Equal(replay.body, body) || !slices.Equal(replay.header.Values("Location"), lost.Header.Values("Location")) {
			t.Fatal("replay changed the accepted resend or its Location")
		}
		before.requireSame(t, site.observeResend(t, id, k, body))
	}
	requireReplay(key, lost.Body, first)
	next := `"` + uuid.New().String() + `"`
	send(t, api, requestWithKey(next), 429, "rate_limited")
	first.requireSame(t, site.observeResend(t, id, key, lost.Body))
	requireReplay(key, lost.Body, first)

	site.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '1 minute' WHERE invitation_id=$1", id)
	again := send(t, api, requestWithKey(next), 202, "")
	if acceptance(again.header, again.body) == requestID {
		t.Fatal("the previously limited key did not yield a new acceptance")
	}
	second := site.observeResend(t, id, next, again.body)
	first.requireAdditionalResend(t, second)
	requireReplay(next, again.body, second)
	other := collection + "/" + missingID + "/resends"
	send(t, api, resend(other, ""), 422, "idempotency_payload_mismatch").hides(t, id)
	site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
	send(t, api, resend(other, ""), 403, "forbidden").hides(t, requestID)
	send(t, api, resend(path, ""), 403, "forbidden").hides(t, requestID)
	second.requireSame(t, site.observeResend(t, id, next, again.body))
}
