//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/webtest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func (site *invitationSite) serveProfile(t *testing.T, mount bearerapi.Mount[app.Config]) *httptest.Server {
	t.Helper()
	api := httptest.NewTestServer(t, site.profileHandler(t, site.App, mount))
	api.Start()
	return api
}

func (site *invitationSite) profileHandler(t *testing.T, pool *pgxpool.Pool, mount bearerapi.Mount[app.Config]) http.Handler {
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
	mux := http.NewServeMux()
	var checks bearerapi.API
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		var err error
		checks, err = mount(pool, app.Config{Server: cfg, TeamID: site.team}, extra)
		if err != nil {
			return err
		}
		return identity.Protect(mux, checks.Routes...)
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
	return server
}

func (site *invitationSite) serveMail(t *testing.T, disabled bool) *httptest.Server {
	t.Helper()
	return site.serveProfile(t, mailProfile(t, disabled))
}

func mailProfile(t *testing.T, disabled bool) bearerapi.Mount[app.Config] {
	t.Helper()
	return func(pool *pgxpool.Pool, c app.Config, extra *proc.Scope) (bearerapi.API, error) {
		cfg := app.MailConfig{Config: c}
		check(t, cfg.ResendDisabled.Encode(disabled))
		return mailapi.Mount()(pool, cfg, extra)
	}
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
			send(t, api, request(t, api, http.MethodGet, "/readyz", ""), 200, "")
			id := create(t, api, site.signed(t, post(t, api, payload), "admin"))
			send(t, api, site.signed(t, request(t, api, http.MethodGet, collection+"/"+id, ""), "admin"), 200, "")
			r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
			send(t, api, site.signed(t, r, "admin"), 404, "not_found")
			site.count(t, 1)
			if profile == "events" {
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
	s := newDelegationSuite(t)
	cfg := app.Config{
		ListenOn: freeAddress(t), TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8,
		TLS:    web.TLS{CertFile: s.dir + "/server.pem", KeyFile: s.dir + "/server.key"},
		TeamID: s.site.team, Postgres: s.site.Cluster.Config("invitations_app"),
	}
	cfg.Identity.Issuer, cfg.Identity.CAFile = s.site.issuer.Issuer, s.dir+"/oidc-ca.pem"
	cfg.Identity.ClientID, cfg.Identity.Audience = "team-web", "team-api"
	bin := buildBinary(t, s.dir, "jobs-api", "../jobs/cmd/api")
	server := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 8 * time.Second}, bin, "-f", writeJSONFile(t, s.dir, "api.yaml", cfg))
	s.waitPortal(t, server, cfg.ListenOn, 200)
	defer s.stopChild(t, server)
	t.Logf("Local Mail API PID %d", server.PID())
	health := s.dialRPC(t, s.rpc1Addr, "probe.test")
	token := s.site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "client_id": "team-web", "aud": "team-api", "scope": "invitations.get invitations.create",
	})
	createAndRead := func(addr, bearer string) string {
		t.Helper()
		status, headers, body := s.portalPost(t, addr, bearer, `"`+uuid.New().String()+`"`, payload)
		if status != 201 {
			t.Fatalf("create HTTP %d: %s", status, body)
		}
		status, _, body = s.portalGet(t, addr, bearer, headers.Get("Location"))
		var got api.Invitation
		check(t, json.Unmarshal(body, &got))
		if status != 200 || got.Email != email || headers.Get("Location") != collection+"/"+got.ID {
			t.Fatalf("get HTTP %d: %s", status, body)
		}
		return got.ID
	}
	resend := func(id, key string, want int, code string) reply {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+cfg.ListenOn+collection+"/"+id+"/resends", http.NoBody)
		check(t, err)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Idempotency-Key", `"`+key+`"`)
		resp, err := s.httpsClient.Do(r)
		check(t, err)
		return checkResponse(t, resp, want, code)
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
	db := connectConn(t, s.site.Cluster.AdminDSN("invitations"))
	old, oldKey := createAndRead(cfg.ListenOn, token), uuid.New().String()
	previous := accept(old, oldKey)
	fresh, newKey := createAndRead(s.portal1Addr, s.userToken), uuid.New().String()
	for _, permission := range []string{"SELECT ON app.invitation_resend_source", "UPDATE (requested_at) ON app.invitation_resends"} {
		s.site.exec(t, "REVOKE "+permission+" FROM invitations_app")
		s.waitPortal(t, server, cfg.ListenOn, 503)
		status, _, _ := s.portalGet(t, cfg.ListenOn, token, "/livez")
		if status != 200 || !rpcclient.Ready(t.Context(), health) {
			t.Fatalf("%s affected liveness or Create/Get RPC", permission)
		}
		createAndRead(s.portal1Addr, s.userToken)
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
		s.site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", old)
		resend(old, oldKey, 403, "forbidden").hides(t, previous)
		s.site.exec(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", old)
		s.site.exec(t, "GRANT "+permission+" TO invitations_app")
		s.waitPortal(t, server, cfg.ListenOn, 200)
	}
	requestID := accept(fresh, newKey)
	if accept(fresh, newKey) != requestID {
		t.Fatal("recovered resend did not replay")
	}
	expect(t, db, `SELECT count(*)=1 AND (SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1)=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		JOIN app.invitation_resends r ON r.invitation_id=d.source_id
		WHERE d.source_id=$1 AND d.delivery_key=$2 AND j.kind='mail_send_v1' AND d.status='pending'`,
		fresh, "invitation:resend:"+requestID)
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
			AND r.tenant_id=$4 AND r.principal_id=$5
			AND d.source_id=$1 AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail'
			AND j.state='available' AND j.attempt=0)`, id, strings.Trim(operationKey, `"`), body, site.team, site.account).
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
	checkResendRefusal(t, "rate_limit", func() { send(t, api, requestWithKey(next), 429, "rate_limited") })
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

type savedResend struct {
	invitationID, requestID, deliveryID string
	requestedAt                         time.Time
	jobID                               int64
}

func (site *invitationSite) pendingResend(t *testing.T, id, k string, total int) savedResend {
	t.Helper()
	var saved savedResend
	check(t, site.Admin.QueryRow(t.Context(), `SELECT s.invitation_id, r.response->>'request_id', d.delivery_id, s.requested_at, j.id
		FROM app.request_receipt r
		JOIN app.invitation_resends s ON s.invitation_id::text=r.response->>'invitation_id'
		JOIN app.mail_deliveries d ON d.source_id=s.invitation_id AND d.delivery_key='invitation:resend:'||(r.response->>'request_id')
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE r.operation='invitations.resend' AND r.http_status=202 AND r.tenant_id=$1 AND r.principal_id=$2
			AND r.idempotency_key=$3 AND s.invitation_id=$4 AND d.status='pending' AND j.attempt=0
			AND (SELECT count(*) FROM app.request_receipt)=$5 AND (SELECT count(*) FROM app.mail_deliveries)=$5
			AND (SELECT count(*) FROM app.river_job)=$5`, site.team, site.account, strings.Trim(k, `"`), id, total).
		Scan(&saved.invitationID, &saved.requestID, &saved.deliveryID, &saved.requestedAt, &saved.jobID))
	return saved
}

func (saved savedResend) checkReply(t *testing.T, result reply) {
	t.Helper()
	var accepted struct {
		RequestID    string `json:"request_id"`
		InvitationID string `json:"invitation_id"`
	}
	check(t, json.Unmarshal(result.body, &accepted, json.RejectUnknownMembers(true)))
	if accepted.RequestID != saved.requestID || accepted.InvitationID != saved.invitationID ||
		!slices.Equal(result.header.Values("Location"), []string{collection + "/" + saved.invitationID}) {
		t.Fatalf("unexpected resend acceptance: %s %v", result.body, result.header)
	}
}

func (site *invitationSite) resend(t *testing.T, api *httptest.Server, id, k string) *http.Request {
	t.Helper()
	r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
	r.Header.Set("Idempotency-Key", k)
	return site.signed(t, r, "admin")
}

func TestResendPilot(t *testing.T) {
	a := newMailSite(t)
	b := seedSite(t, a.testDB)
	on, off := a.serveMail(t, false), b.serveMail(t, true)
	x := create(t, on, a.signed(t, post(t, on, payload), "admin"))
	y := create(t, off, b.signed(t, post(t, off, payload), "admin"))
	a.count(t, 2)
	accepted := send(t, on, a.resend(t, on, x, key), 202, "")
	pilot := a.pendingResend(t, x, key, 3)
	pilot.checkReply(t, accepted)
	send(t, off, b.resend(t, off, y, key), 403, "forbidden")
	if a.pendingResend(t, x, key, 3) != pilot {
		t.Fatal("control team changed the pilot resend")
	}
	b.requireFreeSlot(t, y)

	a.exec(t, "UPDATE app.team_members SET can_invite=false WHERE team_id=$1", a.team)
	send(t, on, a.resend(t, on, x, key), 403, "forbidden").hides(t, pilot.requestID)
	send(t, on, a.resend(t, on, x, `"`+uuid.New().String()+`"`), 403, "forbidden")
	off.Close()
	replacement := b.serveMail(t, false)
	accepted = send(t, replacement, b.resend(t, replacement, y, key), 202, "")
	b.pendingResend(t, y, key, 4).checkReply(t, accepted)
	send(t, on, a.resend(t, on, x, key), 403, "forbidden").hides(t, pilot.requestID)
}

func (site *invitationSite) requireFreeSlot(t *testing.T, id string) {
	t.Helper()
	var free bool
	check(t, site.Admin.QueryRow(t.Context(), "SELECT NOT EXISTS(SELECT FROM app.invitation_resends WHERE invitation_id=$1)", id).Scan(&free))
	if !free {
		t.Fatal("disabled replica spent the resend quota")
	}
}

func TestResendRecovery(t *testing.T) {
	for _, scenario := range []string{"LostReply", "StaleWriter"} {
		t.Run(scenario, func(t *testing.T) {
			s := newDispatchSuite(t)
			site := seedSite(t, openDB(t, s.cluster))
			site.mail = true
			on := site.serveMail(t, false)
			id := create(t, on, site.signed(t, post(t, on, payload), "admin"))
			k := `"` + uuid.New().String() + `"`
			var off *httptest.Server
			if scenario == "LostReply" {
				lost, err := webtest.LoseReply(on.Config.Handler, site.resend(t, on, id, k))
				check(t, err)
				if lost.StatusCode != http.StatusAccepted {
					t.Fatalf("invalid resend acceptance before disconnect (HTTP %d)", lost.StatusCode)
				}
				site.pendingResend(t, id, k, 2).checkReply(t, reply{header: lost.Header, body: lost.Body})
				off = site.serveMail(t, true)
			} else {
				off = site.serveMail(t, true)
				send(t, off, site.resend(t, off, id, k), 403, "forbidden")
				site.count(t, 1)
				site.requireFreeSlot(t, id)
				accepted := send(t, on, site.resend(t, on, id, k), 202, "")
				site.pendingResend(t, id, k, 2).checkReply(t, accepted)
			}
			saved := site.pendingResend(t, id, k, 2)
			for _, api := range []*httptest.Server{off, on} {
				saved.checkReply(t, send(t, api, site.resend(t, api, id, k), 202, ""))
				mismatch := send(t, api, site.resend(t, api, missingID, k), 422, "idempotency_payload_mismatch")
				mismatch.hides(t, saved.requestID)
				mismatch.hides(t, id)
			}
			if scenario == "LostReply" {
				site.exec(t, "UPDATE app.team_members SET active=false")
				for _, api := range []*httptest.Server{off, on} {
					for _, r := range []*http.Request{site.resend(t, api, id, k), site.resend(t, api, missingID, k), site.resend(t, api, id, key)} {
						denied := send(t, api, r, 403, "forbidden")
						denied.hides(t, saved.requestID)
						denied.hides(t, id)
					}
				}
			} else {
				site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
			}
			on.Close()
			if site.pendingResend(t, id, k, 2) != saved {
				t.Fatal("replay changed quota or delivery")
			}
			if scenario == "StaleWriter" {
				s.runUntil(t, s.client, `SELECT count(*)=2 AND bool_and(status='cancelled' AND last_error_code='revoked' AND attempt_count=0)
					FROM app.mail_deliveries WHERE source_id=$1`, id)
				if s.mailSrv.callsTotal() != 0 {
					t.Fatal("revoked invitation contacted provider")
				}
				return
			}
			s.runUntil(t, s.client, `SELECT count(*)=2 AND bool_and(status='sent' AND finalized_at IS NOT NULL)
				FROM app.mail_deliveries WHERE source_id=$1`, id)
			msg, ok := s.mailSrv.byKey(saved.deliveryID)
			if !ok || !slices.Equal(msg.To, []string{email}) || !strings.Contains(msg.Text, id) || s.mailSrv.callsFor(saved.deliveryID) != 1 {
				t.Fatalf("provider did not receive the accepted resend once: %+v", msg)
			}
			s.assertSQL(t, "SELECT provider_message_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1", saved.deliveryID, msg.ID)
		})
	}
}

func TestResendWinner(t *testing.T) {
	site := newMailSite(t)
	on := site.serveMail(t, false)
	y := create(t, on, site.signed(t, post(t, on, changed), "admin"))
	for _, tc := range []struct {
		name              string
		different, revoke bool
	}{
		{"Same", false, false},
		{"Different", true, false},
		{"RevokedSame", false, true},
		{"RevokedDifferent", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := `"` + uuid.New().String() + `"`
			r := site.signed(t, post(t, on, payload), "admin")
			r.Header.Set("Idempotency-Key", k)
			x := create(t, on, r)
			var total int
			check(t, site.Admin.QueryRow(t.Context(), "SELECT count(*)+1 FROM app.request_receipt").Scan(&total))
			target := x
			if tc.different {
				target = y
			}
			hold := &holdWriter{make(chan struct{}, 1), make(chan struct{})}
			release := sync.OnceFunc(func() { close(hold.release) })
			defer release()
			other, db := *site, *site.testDB
			db.App = newSingleSlot(t, site.Cluster.Config("invitations_app"), hold)
			other.testDB = &db
			off := other.serveMail(t, true)
			logs := captureLogs(t)
			done := pending(t, &replica{Server: off}, site.resend(t, off, target, k))
			select {
			case <-hold.arrived:
			case <-time.After(2 * time.Second):
				t.Fatal("disabled replica did not miss the receipt")
			}
			accepted := send(t, on, site.resend(t, on, x, k), 202, "")
			saved := site.pendingResend(t, x, k, total)
			saved.checkReply(t, accepted)
			if tc.revoke {
				site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", x)
			}
			release()
			switch {
			case tc.revoke:
				denied := done(403, "forbidden")
				denied.hides(t, x)
				denied.hides(t, saved.requestID)
				denied.hides(t, "idempotency_payload_mismatch")
			case tc.different:
				mismatch := done(422, "idempotency_payload_mismatch")
				mismatch.hides(t, x)
				mismatch.hides(t, saved.requestID)
			default:
				saved.checkReply(t, done(202, ""))
				if !strings.Contains(logs.String(), `"op_outcome":"replayed_race"`) {
					t.Fatal("missing contender race replay diagnostic")
				}
			}
			if site.pendingResend(t, x, k, total) != saved {
				t.Fatal("contender changed the winning resend")
			}
		})
	}
}

func checkResendRefusal(t *testing.T, wantCause string, send func()) {
	t.Helper()
	reader := oteltest.RecordMetrics(t)
	send()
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
		r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
		checkResendRefusal(t, wantCause, func() { send(t, api, site.signed(t, r, "admin"), 403, "forbidden").hides(t, id) })
		site.count(t, 1)
		var got time.Time
		check(t, site.Admin.QueryRow(t.Context(), "SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1", id).Scan(&got))
		if !got.Equal(requestedAt) {
			t.Fatalf("refusal moved the resend slot from %v to %v", requestedAt, got)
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

func (site *invitationSite) resendRequest(t *testing.T, api *httptest.Server, id, key string) *http.Request {
	t.Helper()
	r := site.resend(t, api, id, `"`+key+`"`)
	r.Header.Del("Content-Type")
	return r
}

func (site *invitationSite) raceResends(t *testing.T, id, k1, k2 string) (*httptest.Server, reply) {
	t.Helper()
	cfg := site.Cluster.Config("invitations_app")
	a, b := new(ownershipTracer), new(ownershipTracer)
	first, second := newSingleSlot(t, cfg, a), newSingleSlot(t, cfg, b)
	handler := site.profileHandler(t, first, mailProfile(t, false))
	dropped := make(chan *httptest.ResponseRecorder, 1)
	winner := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, r)
		select {
		case dropped <- out:
		case <-r.Context().Done():
		}
		panic(http.ErrAbortHandler)
	}))
	winner.Start()
	other := httptest.NewTestServer(t, site.profileHandler(t, second, mailProfile(t, false)))
	other.Start()
	observer := connectConn(t, site.Cluster.AdminDSN("invitations"))
	var holder, waiter int
	check(t, first.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&holder))
	check(t, second.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&waiter))

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	missA, missB := make(chan struct{}), make(chan struct{})
	atCommit, release := make(chan struct{}), make(chan struct{})
	a.mu.Lock()
	a.onLookupMiss = func() { close(missA) }
	a.commitHook = func() {
		close(atCommit)
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	a.mu.Unlock()
	b.mu.Lock()
	b.onLookupMiss = func() {
		close(missB)
		select {
		case <-atCommit:
		case <-ctx.Done():
		}
	}
	b.mu.Unlock()

	r := site.resendRequest(t, winner, id, k1).WithContext(ctx)
	loser := pending(t, &replica{Server: other}, site.resendRequest(t, other, id, k2))
	select {
	case <-missB:
	case <-ctx.Done():
		t.Fatal("B did not miss its receipt")
	}
	var workers sync.WaitGroup
	var lost error
	workers.Go(func() {
		resp, err := winner.Client().Do(r)
		if resp != nil {
			resp.Body.Close()
		}
		lost = err
	})
	defer func() {
		cancel()
		workers.Wait()
	}()
	awaitResendLock(t, observer, holder, waiter)
	close(release)
	workers.Wait()
	select {
	case <-missA:
	default:
		t.Fatal("A did not miss its receipt")
	}
	if lost == nil || ctx.Err() != nil {
		t.Fatalf("expected a dropped HTTP response, got %v (context: %v)", lost, ctx.Err())
	}
	loser(429, "rate_limited")
	select {
	case out := <-dropped:
		if out.Code != http.StatusAccepted {
			t.Fatalf("dropped HTTP %d: %s", out.Code, out.Body)
		}
		return other, reply{header: out.Header(), body: out.Body.Bytes()}
	case <-ctx.Done():
		t.Fatal("A did not produce a response")
		return nil, reply{}
	}
}

func awaitResendLock(t *testing.T, observer *pgx.Conn, holder, waiter int) {
	t.Helper()
	pgtest.AwaitSQL(t, observer, time.Second, 5*time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE ($2::integer=0 OR pid=$2) AND wait_event_type='Lock'
		AND query LIKE 'INSERT INTO app.invitation_resends %'
		AND $1::integer=ANY(pg_blocking_pids(pid)))`, holder, waiter)
}

func (site *invitationSite) checkUnusedResendKey(t *testing.T, key string) {
	t.Helper()
	var unused bool
	check(t, site.Admin.QueryRow(t.Context(), `SELECT NOT EXISTS (SELECT FROM app.request_receipt
		WHERE tenant_id=$1 AND principal_id=$2 AND operation='invitations.resend' AND idempotency_key=$3)`,
		site.team, site.account, key).Scan(&unused))
	if !unused {
		t.Fatal("refused resend consumed the operation key")
	}
}

func TestResendReplicaRace(t *testing.T) {
	site := newMailSite(t)
	actor := svc.Actor{TenantID: site.team, PrincipalID: site.account}
	created, _, err := resendService(t, site.App, actor).Create(t.Context(), actor, uuid.New().String(), email)
	check(t, err)
	id := created.ID
	site.count(t, 1)
	initial := site.resendState(t, id, 0)
	k1, k2 := uuid.New().String(), uuid.New().String()
	other, dropped := site.raceResends(t, id, k1, k2)
	site.checkUnusedResendKey(t, k2)
	accepted := site.checkResend(t, id, k1, dropped)
	first := site.resendState(t, id, 1)
	if first.initial != initial.initial || !first.at.After(initial.at) {
		t.Fatal("resend replaced the initial delivery or failed to claim the slot")
	}
	replay := func(before resendSnapshot) {
		t.Helper()
		result := send(t, other, site.resendRequest(t, other, id, k1), 202, "")
		if site.checkResend(t, id, k1, result) != accepted || site.resendState(t, id, 1) != before {
			t.Fatal("replay changed the acceptance, slot, receipt or mail work")
		}
	}
	replay(first)
	site.checkIndependentResends(t, other, id)
	if site.resendState(t, id, 1) != first {
		t.Fatal("another invitation changed the first invitation's resend")
	}
	site.exec(t, `UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '1 minute' WHERE invitation_id=$1`, id)
	expired := site.resendState(t, id, 1)
	replay(expired)
	next := send(t, other, site.resendRequest(t, other, id, k2), 202, "")
	if site.checkResend(t, id, k2, next) == accepted || !site.resendState(t, id, 2).at.After(expired.at) {
		t.Fatal("the losing key did not create a new request after expiry")
	}
}

type resendSnapshot struct {
	at                                  time.Time
	initial, receipts, deliveries, jobs string
}

func (site *invitationSite) resendState(t *testing.T, id string, resends int) resendSnapshot {
	t.Helper()
	var state resendSnapshot
	var receipts, deliveries, jobs int
	check(t, site.Admin.QueryRow(t.Context(), `WITH
		r AS (SELECT * FROM app.request_receipt WHERE operation='invitations.resend' AND intent=to_jsonb($1::uuid::text)),
		d AS (SELECT * FROM app.mail_deliveries WHERE source_id=$1),
		j AS (SELECT j.* FROM app.river_job j JOIN d ON j.args->>'delivery_id'=d.delivery_id::text)
		SELECT COALESCE((SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1), 'epoch'),
			(SELECT d.delivery_id::text FROM d JOIN j ON j.args->>'delivery_id'=d.delivery_id::text
				WHERE d.delivery_key='invitation:'||$1::uuid::text AND j.kind='mail_send_v1' AND j.queue='mail'),
			(SELECT count(*) FROM r), (SELECT count(*) FROM d), (SELECT count(*) FROM j),
			(SELECT COALESCE(jsonb_agg(r ORDER BY idempotency_key)::text,'[]') FROM r),
			(SELECT jsonb_agg(delivery_id ORDER BY delivery_id)::text FROM d),
			(SELECT jsonb_agg(id ORDER BY id)::text FROM j)`, id).
		Scan(&state.at, &state.initial, &receipts, &deliveries, &jobs, &state.receipts, &state.deliveries, &state.jobs))
	if receipts != resends || deliveries != resends+1 || jobs != resends+1 {
		t.Fatalf("invitation %s after %d resends: receipts=%d deliveries=%d jobs=%d", id, resends, receipts, deliveries, jobs)
	}
	return state
}

func (site *invitationSite) checkResend(t *testing.T, id, key string, result reply) string {
	t.Helper()
	var accepted struct {
		RequestID    string `json:"request_id"`
		InvitationID string `json:"invitation_id"`
	}
	check(t, json.Unmarshal(result.body, &accepted, json.RejectUnknownMembers(true)))
	if accepted.InvitationID != id || !strict.ValidUUID(accepted.RequestID) || result.header.Get("Location") != collection+"/"+id {
		t.Fatalf("invalid acceptance: %s %v", result.body, result.header)
	}
	var matched bool
	check(t, site.Admin.QueryRow(t.Context(), `SELECT count(*)=1 FROM app.request_receipt r
		JOIN app.mail_deliveries d ON d.delivery_key='invitation:resend:'||(r.response->>'request_id')
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE r.operation='invitations.resend' AND r.tenant_id=$1 AND r.principal_id=$2 AND r.idempotency_key=$3
			AND r.http_status=202 AND r.response->>'invitation_id'=$4::uuid::text AND r.response->>'request_id'=$5
			AND d.source_id=$4 AND j.kind='mail_send_v1' AND j.queue='mail'`,
		site.team, site.account, key, id, accepted.RequestID).Scan(&matched))
	if !matched {
		t.Fatal("acceptance does not match exactly one receipt, delivery and River job")
	}
	return accepted.RequestID
}

func (site *invitationSite) checkIndependentResends(t *testing.T, api *httptest.Server, original string) {
	t.Helper()
	resend := func(owner *invitationSite, server *httptest.Server) {
		t.Helper()
		r := post(t, server, changed)
		r.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
		id := create(t, server, owner.signed(t, r, "admin"))
		before := owner.resendState(t, id, 0)
		k := uuid.New().String()
		owner.checkResend(t, id, k, send(t, server, owner.resendRequest(t, server, id, k), 202, ""))
		after := owner.resendState(t, id, 1)
		if after.initial != before.initial || !after.at.After(before.at) {
			t.Fatal("independent resend failed to preserve the original mail or claim its own slot")
		}
	}
	resend(site, api)
	other := seedSite(t, site.testDB)
	server := other.serveMail(t, false)
	resend(other, server)
	send(t, server, other.resendRequest(t, server, original, uuid.New().String()), 403, "forbidden").hides(t, original)
}

func TestResendSlotLockTimeout(t *testing.T) {
	site := newMailSite(t)
	api := site.serveMail(t, false)
	id := create(t, api, site.signed(t, post(t, api, payload), "admin"))
	site.exec(t, `INSERT INTO app.invitation_resends (invitation_id,requested_at)
		VALUES ($1,clock_timestamp()-interval '1 minute')`, id)
	before := site.resendState(t, id, 0)
	observer := connectConn(t, site.Cluster.AdminDSN("invitations"))
	lock := beginMembershipTx(t, site.Admin)
	var locked time.Time
	check(t, lock.QueryRow(t.Context(), `SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1 FOR UPDATE`, id).Scan(&locked))
	logs := captureLogs(t)
	k := uuid.New().String()
	done := pending(t, &replica{Server: api}, site.resendRequest(t, api, id, k))
	awaitResendLock(t, observer, int(lock.Conn().PgConn().PID()), 0)
	done(503, "dependency_unavailable")
	actor := svc.Actor{TenantID: site.team, PrincipalID: site.account}
	ref := actor.InvitationScope(svc.ResendInvitation, k).Ref()
	event, _ := findPGPhase(t, parsePGDiagnosticEvents(logs.String(), ref), "write", "unavailable")
	site.checkUnusedResendKey(t, k)
	if event.Cause != "55P03" || site.resendState(t, id, 0) != before {
		t.Fatalf("expected a lock timeout with no changes, got %s", event.Cause)
	}
	check(t, lock.Rollback(t.Context()))
	site.checkResend(t, id, k, send(t, api, site.resendRequest(t, api, id, k), 202, ""))
	if !site.resendState(t, id, 1).at.After(locked) {
		t.Fatal("retry did not advance the expired slot")
	}
}
