//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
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
	auth, err := bearer.Bearer(trust, identity.Profile{ClientID: "team-web", Audience: "team-api"}, app.Options().Scope)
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
		mux, err = bearer.Protect(checks.Routes...)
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

func TestInvitationsJobsHTTP(t *testing.T) {
	cluster := pgtest.Start(t)
	issuer := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	t.Run("lost_reply", func(t *testing.T) { testLostInvitationReply(t, newMailSiteOn(t, cluster, issuer)) })
	t.Run("resend_readiness", func(t *testing.T) { testResendReadiness(t, newMailSiteOn(t, cluster, issuer)) })
	t.Run("resend_revocation", func(t *testing.T) { testResendRevocation(t, newMailSiteOn(t, cluster, issuer)) })
	t.Run("resend_admission", func(t *testing.T) { testResendAdmission(t, newMailSiteOn(t, cluster, issuer)) })
	t.Run("local_mail_readiness", func(t *testing.T) { testLocalMailReadiness(t, newMailSiteOn(t, cluster, issuer)) })
	t.Run("trust_config_and_lifecycle", func(t *testing.T) { testInvitationTrustConfigAndLifecycle(t, cluster) })
}

func testResendRequiresLocalMail(t *testing.T, cluster *pgtest.Cluster) {
	dropOwner(t, cluster, "invitations")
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

func testResendReadiness(t *testing.T, site *invitationSite) {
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
	reader := oteltest.RecordMetrics(t)
	for _, permission := range []string{"SELECT ON app.invitation_resend_source", "UPDATE (requested_at) ON app.invitation_resends", "INSERT (args) ON app.river_job"} {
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
	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatal("only the missing resend source should count as an authorization dependency failure")
	}
	if reason, _ := points[0].Attributes.Value("access.reason"); reason.AsString() != "source_unavailable" {
		t.Fatalf("unexpected authorization failure: %v", reason)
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

func testResendRevocation(t *testing.T, site *invitationSite) {
	server := site.serveMail(t)
	db := connectConn(t, site.Cluster.AdminDSN("invitations"))
	ctx := t.Context()
	id := create(t, server, site.signed(t, post(t, server, payload), "admin"))
	request := func() *http.Request {
		return site.resend(t, server, id, key)
	}
	for _, change := range []struct {
		revoke, restore string
	}{
		{"UPDATE app.team_members SET can_invite=false", "UPDATE app.team_members SET can_invite=true"},
		{"UPDATE app.invitations SET access_revoked=true", "UPDATE app.invitations SET access_revoked=false"},
	} {
		revoker := beginMembershipTx(t, site.Admin)
		_, err := revoker.Exec(ctx, change.revoke)
		check(t, err)
		done := pending(t, &replica{Server: server}, request())
		pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_locks WHERE relation='app.request_receipt'::regclass
			AND mode='RowExclusiveLock' AND granted AND $1::integer=ANY(pg_blocking_pids(pid)))`, revoker.Conn().PgConn().PID())
		check(t, postgres.Commit(ctx, revoker))
		done(403, "forbidden").hides(t, id)
		send(t, server, request(), 403, "forbidden").hides(t, id)
		site.count(t, 1)
		expect(t, db, "SELECT NOT EXISTS(TABLE app.invitation_resends)")
		site.exec(t, change.restore)
	}
	accepted := send(t, server, request(), 202, "")
	site.exec(t, "UPDATE app.request_receipt SET comparison_version=7 WHERE operation='invitations.resend'")
	site.exec(t, "UPDATE app.invitations SET access_revoked=true")
	send(t, server, request(), 403, "forbidden").hides(t, id)
	site.exec(t, "UPDATE app.invitations SET access_revoked=false")
	send(t, server, request(), 500, "outcome_unknown").hides(t, id)
	site.exec(t, "UPDATE app.request_receipt SET comparison_version=1 WHERE operation='invitations.resend'")
	if replay := send(t, server, request(), 202, ""); !bytes.Equal(replay.body, accepted.body) {
		t.Fatal("restoring access and receipt version lost the original acceptance")
	}
}

func testResendAdmission(t *testing.T, site *invitationSite) {
	server := site.serveMail(t)
	db := connectConn(t, site.Cluster.AdminDSN("invitations"))
	ctx := t.Context()
	id := create(t, server, site.signed(t, post(t, server, payload), "admin"))
	second := site.signed(t, post(t, server, payload), "admin")
	second.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	other := create(t, server, second)
	reader := oteltest.RecordMetrics(t)
	attempt := func(target, key string) *http.Request {
		return site.resend(t, server, target, `"`+key+`"`)
	}
	race := func(a, b string) [2]probe.HTTPResult {
		t.Helper()
		reqs := [2]*http.Request{attempt(id, a), attempt(id, b)}
		var replies [2]probe.HTTPResult
		check(t, postgrestest.PrepareWriters(ctx, site.App, len(reqs)))
		check(t, postgrestest.ConcurrentWrites(ctx, db, pgx.Identifier{"app", "request_receipt"}, len(reqs), func(ctx context.Context, i int) error {
			replies[i] = probe.SendWith(server.Client(), reqs[i].WithContext(ctx), 4096)
			return replies[i].Err
		}))
		return replies
	}
	acceptance := func(r probe.HTTPResult) svc.ResendAccepted {
		t.Helper()
		var got svc.ResendAccepted
		if r.Status != 202 || r.Header.Get("Location") != collection+"/"+id ||
			json.Unmarshal(r.Body, &got, json.RejectUnknownMembers(true)) != nil ||
			got.InvitationID != id || !strict.ValidUUID(got.RequestID) {
			t.Fatalf("invalid resend acceptance: %d %s", r.Status, r.Body)
		}
		return got
	}
	winner, denied := uuid.New().String(), uuid.New().String()
	pair := race(winner, denied)
	if pair[0].Status == 429 {
		winner, denied = denied, winner
		pair[0], pair[1] = pair[1], pair[0]
	}
	first := acceptance(pair[0])
	var problem struct {
		Code string `json:"code"`
	}
	if pair[1].Status != 429 || pair[1].Header.Get("Location") != "" || json.Unmarshal(pair[1].Body, &problem) != nil || problem.Code != "rate_limited" {
		t.Fatalf("second key returned %d %s", pair[1].Status, pair[1].Body)
	}
	var slot time.Time
	check(t, db.QueryRow(ctx, "SELECT requested_at FROM app.invitation_resends WHERE invitation_id=$1", id).Scan(&slot))
	if got := acceptance(probe.Send(attempt(id, winner), 4096)); got != first {
		t.Fatal("lookup replay changed the accepted request")
	}
	send(t, server, attempt(other, winner), 422, "idempotency_payload_mismatch").hides(t, first.RequestID)
	expect(t, db, `SELECT requested_at=$2 AND NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$3)
		AND (SELECT count(*) FROM app.mail_deliveries)=3 AND (SELECT count(*) FROM app.river_job)=3
		FROM app.invitation_resends WHERE invitation_id=$1`, id, slot, denied)

	site.exec(t, "UPDATE app.invitation_resends SET requested_at=requested_at-interval '1 minute' WHERE invitation_id=$1", id)
	reused := race(denied, denied)
	next := acceptance(reused[0])
	if next != acceptance(reused[1]) || next == first {
		t.Fatal("race replay did not recover the single new acceptance")
	}
	send(t, server, attempt(id, uuid.New().String()), 429, "rate_limited")
	expect(t, db, `SELECT count(*)=2 AND count(DISTINCT j.id)=2 AND (SELECT count(*) FROM app.river_job)=4
		AND (SELECT count(*) FROM app.mail_deliveries)=4
		FROM app.request_receipt r JOIN app.mail_deliveries d ON d.delivery_key='invitation:resend:'||(r.response->>'request_id')
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text AND j.kind='mail_send_v1'
		WHERE r.operation='invitations.resend' AND r.http_status=202 AND r.response_version=1 AND r.comparison_version=1
		AND r.intent#>>'{}'=$1 AND r.response->>'invitation_id'=$1 AND d.source_id::text=$1
		AND (r.idempotency_key, r.response->>'request_id') IN (($2::uuid,$3::text), ($4::uuid,$5::text))`,
		id, winner, first.RequestID, denied, next.RequestID)
	outcomes := map[string]int64{}
	for _, p := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
		if op, _ := p.Attributes.Value("operation"); op.AsString() == "invitations.resend" {
			outcome, _ := p.Attributes.Value("op_outcome")
			outcomes[outcome.AsString()] += p.Value
		}
	}
	if !maps.Equal(outcomes, map[string]int64{"created": 2, "replayed": 1, "replayed_race": 1, "denied": 2, "mismatch": 1}) {
		t.Fatalf("resend command outcomes = %v", outcomes)
	}
}

func (site *invitationSite) resend(t *testing.T, api *httptest.Server, id, k string) *http.Request {
	t.Helper()
	r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
	r.Header.Set("Idempotency-Key", k)
	return site.signed(t, r, "admin")
}
