//go:build integration

package integration_test

import (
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
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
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
	var checks bearerapi.Checks
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		var err error
		checks, err = mount(mux, site.App, app.Config{Server: cfg, TeamID: site.team}, extra)
		return err
	})
	t.Cleanup(resources.Close)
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

	accepted := send(t, api, resend(path, ""), 202, "")
	saved := site.pendingResend(t, id, key, 2)
	saved.checkReply(t, accepted)
	again := resend(path, "")
	again.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	send(t, api, again, 429, "rate_limited")
	other := collection + "/" + missingID + "/resends"
	send(t, api, resend(other, ""), 422, "idempotency_payload_mismatch").hides(t, id)
	site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", id)
	send(t, api, resend(other, ""), 403, "forbidden").hides(t, saved.requestID)
	send(t, api, resend(path, ""), 403, "forbidden").hides(t, saved.requestID)
	if site.pendingResend(t, id, key, 2) != saved {
		t.Fatal("refusal changed the accepted resend")
	}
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
				lost := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					on.Config.Handler.ServeHTTP(httptest.NewRecorder(), r)
					panic(http.ErrAbortHandler)
				}))
				lost.Start()
				if resp, err := lost.Client().Do(site.resend(t, lost, id, k)); err == nil {
					resp.Body.Close()
					t.Fatal("expected a lost response")
				}
				lost.Close()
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
