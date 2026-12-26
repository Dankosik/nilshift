//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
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
	var accepted struct {
		RequestID    string `json:"request_id"`
		InvitationID string `json:"invitation_id"`
	}
	if lost.StatusCode != http.StatusAccepted || lost.Header.Get("Location") != collection+"/"+id ||
		json.Unmarshal(lost.Body, &accepted, json.RejectUnknownMembers(true)) != nil || accepted.RequestID == "" || accepted.InvitationID != id {
		t.Fatalf("invalid resend acceptance before disconnect (HTTP %d)", lost.StatusCode)
	}
	requestID := accepted.RequestID
	resendJob := func() int64 {
		t.Helper()
		var jobID int64
		check(t, site.Admin.QueryRow(t.Context(), `SELECT j.id FROM app.request_receipt r
			JOIN app.mail_deliveries d ON d.delivery_key='invitation:resend:' || (r.response->>'request_id')
			JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE r.operation='invitations.resend' AND r.http_status=202 AND r.response=$1::jsonb
			AND d.source_id=$2 AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail'
			AND (SELECT count(*) FROM app.request_receipt)=2 AND (SELECT count(*) FROM app.mail_deliveries)=2
			AND (SELECT count(*) FROM app.river_job)=2`, lost.Body, id).Scan(&jobID))
		return jobID
	}
	jobID := resendJob()
	replay := send(t, api, resend(path, ""), 202, "")
	if !bytes.Equal(replay.body, lost.Body) || replay.header.Get("Location") != lost.Header.Get("Location") || resendJob() != jobID {
		t.Fatal("replay changed the accepted resend or its delivery job")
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
