//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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
	"example.com/backend/tests/fixtures/pgtest"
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
	cfg := service.Server{ShutdownWaitMillis: 4000, ListenOn: "127.0.0.1:8080", MaxConcurrent: 4, MaxBytes: 4096, TimeoutMillis: 2000}
	mux := http.NewServeMux()
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		checks, err := mount(mux, pool, app.Config{Server: cfg, TeamID: site.team}, extra)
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
	return server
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
	replay := send(t, api, resend(path, ""), 202, "")
	requestID := site.checkResend(t, id, strings.Trim(key, `"`), replay)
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

func (site *invitationSite) resendRequest(t *testing.T, api *httptest.Server, id, key string) *http.Request {
	t.Helper()
	r := request(t, api, http.MethodPost, collection+"/"+id+"/resends", "")
	r.Header.Del("Content-Type")
	r.Header.Set("Idempotency-Key", `"`+key+`"`)
	return site.signed(t, r, "admin")
}

func (site *invitationSite) raceResends(t *testing.T, id, k1, k2 string) (*httptest.Server, reply) {
	t.Helper()
	cfg := site.Cluster.Config("invitations_app")
	a, b := new(ownershipTracer), new(ownershipTracer)
	first, second := newSingleSlot(t, cfg, a), newSingleSlot(t, cfg, b)
	handler := site.profileHandler(t, first, mailapi.Mount())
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
	other := httptest.NewTestServer(t, site.profileHandler(t, second, mailapi.Mount()))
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
	server := other.serveProfile(t, mailapi.Mount())
	resend(other, server)
	send(t, server, other.resendRequest(t, server, original, uuid.New().String()), 403, "forbidden").hides(t, original)
}

func TestResendSlotLockTimeout(t *testing.T) {
	site := newMailSite(t)
	api := site.serveProfile(t, mailapi.Mount())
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
