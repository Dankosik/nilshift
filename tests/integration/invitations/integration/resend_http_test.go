//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/events/producer"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/jobs/mailapi"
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
	cfg := service.Server{ShutdownWaitMillis: 4050, ListenOn: "127.0.0.1:8080", MaxConcurrent: 4, MaxBytes: 4096, TimeoutMillis: 2000}
	var mux *http.ServeMux
	var checks bearerapi.API
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		var err error
		checks, err = mount(site.App, app.Config{Server: cfg, TeamID: site.team}, extra)
		if err != nil {
			return err
		}
		mux, err = identity.Protect(checks.Routes...)
		return err
	})
	cleanupResources(t, resources.Close)
	check(t, err)
	check(t, checks.Schema(t.Context()))
	check(t, checks.Access(t.Context()))
	check(t, resources.CheckAccess(t.Context()))
	server, err := web.NewWithAuth(t.Context(), cfg, mux, auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		web.WithReady(func(ctx context.Context) bool {
			return checks.Access(ctx) == nil && resources.CheckAccess(ctx) == nil
		}))
	check(t, err)
	api := httptest.NewTestServer(t, server)
	api.Start()
	return api
}

func (site *invitationSite) serveMail(t *testing.T) *httptest.Server {
	t.Helper()
	return site.serveProfile(t, mailapi.Mount())
}

func TestResendRequiresLocalMail(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")
	site := seedSite(t, openDB(t, cluster))
	for _, tc := range []struct {
		name   string
		mount  bearerapi.Mount[app.Config]
		events bool
	}{
		{"base", app.Mount(svc.NoDelivery), false},
		{"events", app.Mount(svc.WithDelivery(producer.Attach)), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			site.exec(t, "TRUNCATE app.invitations, app.request_receipt, app.river_job RESTART IDENTITY CASCADE")
			api := site.serveProfile(t, tc.mount)
			send(t, api, request(t, api, http.MethodGet, "/readyz", ""), 200, "")
			id := create(t, api, site.signed(t, post(t, api, payload), "admin"))
			send(t, api, site.signed(t, request(t, api, http.MethodGet, collection+"/"+id, ""), "admin"), 200, "")
			r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
			send(t, api, site.signed(t, r, "admin"), 404, "not_found")
			site.count(t, 1)
			if tc.events {
				site.exec(t, "REVOKE INSERT (args) ON app.river_job FROM invitations_app")
				if got := probe.Get(t.Context(), api.URL+"/readyz", 4096); got.Status != 503 {
					t.Fatalf("events readiness without job insert: %d %v", got.Status, got.Err)
				}
				site.exec(t, "GRANT INSERT (args) ON app.river_job TO invitations_app")
				send(t, api, request(t, api, http.MethodGet, "/readyz", ""), 200, "")
			}
		})
	}
}

func TestResendReadiness(t *testing.T) {
	site := newMailSite(t)
	server := site.serveMail(t)
	base := site.serveProfile(t, app.Mount(svc.NoDelivery))
	createAndRead := func(host *httptest.Server) string {
		t.Helper()
		req := site.signed(t, post(t, host, payload), "admin")
		req.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
		id := create(t, host, req)
		send(t, host, site.signed(t, request(t, host, http.MethodGet, collection+"/"+id, ""), "admin"), 200, "")
		return id
	}
	resend := func(id, key string, want int, code string) reply {
		t.Helper()
		return send(t, server, site.resend(t, server, id, `"`+key+`"`), want, code)
	}
	accept := func(id, key string) string {
		t.Helper()
		var got svc.ResendAccepted
		check(t, json.Unmarshal(resend(id, key, 202, "").body, &got))
		if got.InvitationID != id || got.RequestID == "" {
			t.Fatalf("unexpected acceptance: %+v", got)
		}
		return got.RequestID
	}
	db := connectConn(t, site.Cluster.AdminDSN("invitations"))
	old, oldKey := createAndRead(server), uuid.New().String()
	previous := accept(old, oldKey)
	fresh, newKey := createAndRead(server), uuid.New().String()
	for _, permission := range []string{"SELECT ON app.invitation_resend_source", "UPDATE (requested_at) ON app.invitation_resends"} {
		site.exec(t, "REVOKE "+permission+" FROM invitations_app")
		send(t, server, request(t, server, http.MethodGet, "/readyz", ""), 503, "unavailable")
		send(t, server, request(t, server, http.MethodGet, "/livez", ""), 200, "")
		send(t, base, request(t, base, http.MethodGet, "/readyz", ""), 200, "")
		createAndRead(base)
		var jobs []int64
		check(t, db.QueryRow(t.Context(), "SELECT array_agg(id ORDER BY id) FROM app.river_job").Scan(&jobs))
		resend(fresh, newKey, 503, "dependency_unavailable")
		expect(t, db, `SELECT NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$1)
			AND NOT EXISTS (SELECT FROM app.invitation_resends WHERE invitation_id=$2)
			AND (SELECT count(*)=1 AND bool_and(delivery_key = 'invitation:' || source_id::text)
				FROM app.mail_deliveries WHERE source_id=$2)
			AND (SELECT array_agg(id ORDER BY id) FROM app.river_job)=$3`, newKey, fresh, jobs)
		if accept(old, oldKey) != previous {
			t.Fatal("resend replay lost the original request")
		}
		site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", old)
		resend(old, oldKey, 403, "forbidden").hides(t, previous)
		site.exec(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", old)
		site.exec(t, "GRANT "+permission+" TO invitations_app")
		send(t, server, request(t, server, http.MethodGet, "/readyz", ""), 200, "")
	}
	requestID := accept(fresh, newKey)
	if accept(fresh, newKey) != requestID {
		t.Fatal("recovered resend did not replay")
	}
	resend(fresh, uuid.New().String(), 429, "rate_limited")
	expect(t, db, `SELECT count(*)=1 AND (SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1)=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		JOIN app.invitation_resends r ON r.invitation_id=d.source_id
		WHERE d.source_id=$1 AND d.delivery_key=$2 AND j.kind='mail_send_v1' AND d.status='pending'`,
		fresh, "invitation:resend:"+requestID)
}

func (site *invitationSite) resend(t *testing.T, api *httptest.Server, id, k string) *http.Request {
	t.Helper()
	r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
	r.Header.Set("Idempotency-Key", k)
	return site.signed(t, r, "admin")
}
