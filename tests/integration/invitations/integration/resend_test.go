//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/jobs/producer"
)

func TestInvitationResend(t *testing.T) {
	s := newDispatchSuite(t)
	ctx := t.Context()
	site := seedSite(t, openDB(t, s.cluster))
	actor := svc.Actor{TenantID: site.team, PrincipalID: site.account}
	opened, err := svc.WithMail(producer.Attach, false).Open(s.app)
	check(t, err)
	cleanupResources(t, opened.Close)
	check(t, opened.CheckStartup(ctx))
	t.Run("schema_diagnostics", func(t *testing.T) {
		inv := opened.Service()
		before := s.logs.String()
		s.exec(t, "ALTER TABLE app.invitation_resends ALTER COLUMN requested_at DROP DEFAULT")
		err := inv.CheckSchemaWithResend(t.Context())
		s.execCleanup(t, "ALTER TABLE app.invitation_resends ALTER COLUMN requested_at SET DEFAULT clock_timestamp()")
		if !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckSchemaWithResend without requested_at default = %v, want target rejection", err)
		}
		events := parsePGDiagnosticEvents(strings.TrimPrefix(s.logs.String(), before), "")
		if len(events) != 2 || events[0].Phase != "schema" || events[0].Outcome != "ok" ||
			events[1].Phase != "resend_schema" || events[1].Outcome != "unavailable" || events[1].Cause != "target" {
			t.Fatalf("schema diagnostics = %+v, want schema success followed by resend schema target failure", events)
		}
		check(t, inv.CheckSchemaWithResend(t.Context()))
	})
	service, err := svc.NewServiceContext(4096, actor.TenantID, opened.Service())
	check(t, err)
	key := uuid.New().String()
	initial, _, err := service.Create(ctx, actor, key, email)
	check(t, err)
	if replay, outcome, err := service.Create(ctx, actor, key, email); err != nil || replay != initial || outcome != idempotency.OutcomeReplayed {
		t.Fatalf("replayed create = %+v, %s, %v", replay, outcome, err)
	}
	pending := func(operation, deliveryKey string) (string, int64) {
		t.Helper()
		var delivery string
		var job int64
		check(t, s.admin.QueryRow(ctx, `SELECT d.delivery_id, j.id
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.source_id=$1 AND d.delivery_key=$2 AND d.status='pending'
			AND j.state='available' AND j.attempt=0 AND j.kind='mail_send_v1' AND j.queue='mail'
			AND EXISTS (SELECT FROM app.request_receipt WHERE operation=$3 AND idempotency_key=$4)`,
			initial.ID, deliveryKey, operation, key).Scan(&delivery, &job))
		return delivery, job
	}
	first, firstJob := pending("invitations.create", "invitation:"+initial.ID)
	accepted, outcome, err := service.Resend(ctx, actor, key, initial.ID)
	check(t, err)
	if outcome != idempotency.OutcomeCreated || accepted.InvitationID != initial.ID || !strict.ValidUUID(accepted.RequestID) || accepted.RequestID == key {
		t.Fatalf("resend = %+v, %s", accepted, outcome)
	}
	if replay, outcome, err := service.Resend(ctx, actor, key, initial.ID); err != nil || replay != accepted || outcome != idempotency.OutcomeReplayed {
		t.Fatalf("replayed resend = %+v, %s, %v", replay, outcome, err)
	}
	second, secondJob := pending("invitations.resend", "invitation:resend:"+accepted.RequestID)
	if second == first || secondJob == firstJob {
		t.Fatal("resend reused the initial delivery or job")
	}
	s.mailSrv.queue(second, stubMailAction{dropAfterAccept: true})
	s.runUntil(t, s.client, `SELECT count(*)=2 AND bool_and(status='sent' AND j.state='completed')
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.source_id=$1`, initial.ID)
	s.assertSQL(t, `SELECT count(*)=2 FROM app.mail_deliveries
		WHERE (delivery_id=$1 AND river_job_id=$2) OR (delivery_id=$3 AND river_job_id=$4)`, first, firstJob, second, secondJob)
	for id, calls := range map[string]int{first: 1, second: 2} {
		m, ok := s.mailSrv.byKey(id)
		if !ok || len(m.To) != 1 || m.To[0] != email || !strings.Contains(m.Text, initial.ID) || s.mailSrv.callsFor(id) != calls {
			t.Fatalf("unexpected delivery or attempt count after %d calls", s.mailSrv.callsFor(id))
		}
	}
	s.assertSQL(t, `SELECT (SELECT count(*) FROM app.invitations)=1
		AND (SELECT count(*) FROM app.request_receipt)=2
		AND (SELECT count(*) FROM app.mail_deliveries)=2
		AND (SELECT count(*) FROM app.river_job)=2`)

	id := initial.ID
	requireRefusal := func(who svc.Actor, key, target string, want error) {
		t.Helper()
		if got, outcome, err := service.Resend(ctx, who, key, target); !errors.Is(err, want) || got != (svc.ResendAccepted{}) || outcome != "" {
			t.Fatalf("want %v, got %+v, %s, %v", want, got, outcome, err)
		}
	}
	requireRefusal(actor, key, missingID, idempotency.ErrMismatch)
	s.exec(t, "UPDATE app.request_receipt SET intent=to_jsonb($1::text) WHERE operation='invitations.resend'", missingID)
	requireRefusal(actor, key, missingID, idempotency.ErrUnresolved)
	s.exec(t, "UPDATE app.request_receipt SET intent=to_jsonb($1::text) WHERE operation='invitations.resend'", id)
	requireRefusal(actor, uuid.New().String(), missingID, svc.ErrForbidden)
	for _, other := range []svc.Actor{
		{TenantID: uuid.New().String(), PrincipalID: actor.PrincipalID},
		{TenantID: actor.TenantID, PrincipalID: uuid.New().String()},
	} {
		s.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
			VALUES ($1,$2,true,true,true)`, other.TenantID, other.PrincipalID)
		requireRefusal(other, key, id, svc.ErrForbidden)
	}
	s.exec(t, "UPDATE app.team_members SET can_invite=false")
	requireRefusal(actor, key, missingID, svc.ErrReplayDenied)
	requireRefusal(actor, uuid.New().String(), id, svc.ErrForbidden)
	s.exec(t, "UPDATE app.team_members SET can_invite=true")
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '58 seconds'")
	next := uuid.New().String()
	requireRefusal(actor, next, id, svc.ErrResendLimited)
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '60 seconds'")
	s.exec(t, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM invitations_app")
	if _, _, err := service.Resend(ctx, actor, next, id); err == nil {
		t.Fatal("accepted resend without a River job")
	}
	s.assertSQL(t, `SELECT (SELECT count(*) FROM app.request_receipt)=2
		AND (SELECT count(*) FROM app.mail_deliveries)=2 AND (SELECT count(*) FROM app.river_job)=2
		AND requested_at<=clock_timestamp()-interval '60 seconds' FROM app.invitation_resends`)
	s.exec(t, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_app")
	calls := s.mailSrv.callsTotal()
	if calls != 3 {
		t.Fatalf("provider calls before cleanup = %d, want one initial send and two resend attempts", calls)
	}
	removeCompletedMailJob(t, s.admin, first)
	removeCompletedMailJob(t, s.admin, second)
	api := site.serveMail(t, false)
	postAsAdmin := func(path, body string) *http.Request {
		t.Helper()
		r := request(t, api, http.MethodPost, path, body)
		r.Header.Set("Idempotency-Key", `"`+key+`"`)
		return site.signed(t, r, "admin")
	}
	if got := create(t, api, postAsAdmin(collection, payload)); got != id {
		t.Fatal("create replay returned a different invitation after mail job cleanup")
	}
	send(t, api, postAsAdmin(collection, `{"email":"alex@EXAMPLE.TEST"}`), 422, "idempotency_payload_mismatch").hides(t, id)
	replay := send(t, api, postAsAdmin(collection+"/"+id+"/resends", ""), 202, "")
	var got svc.ResendAccepted
	check(t, json.Unmarshal(replay.body, &got, json.RejectUnknownMembers(true)))
	if got != accepted || s.mailSrv.callsTotal() != calls {
		t.Fatal("late resend replay changed the original acceptance or contacted the provider")
	}
	s.assertSQL(t, `SELECT (SELECT count(*) FROM app.request_receipt)=2
		AND NOT EXISTS(SELECT FROM app.river_job)
		AND (SELECT count(*)=2 AND bool_and(delivery_id IN ($1,$2) AND status='sent') FROM app.mail_deliveries)
		AND requested_at<=clock_timestamp()-interval '60 seconds' FROM app.invitation_resends`, first, second)
	race := s.concurrentResends(t, actor, id, [2]string{next, next})
	check(t, race[0].err)
	check(t, race[1].err)
	if race[1].outcome != idempotency.OutcomeReplayedRace || race[0].accepted != race[1].accepted || race[0].accepted == accepted {
		t.Fatalf("same key = %+v", race)
	}
	var third string
	check(t, s.admin.QueryRow(ctx, `SELECT delivery_id FROM app.mail_deliveries
		WHERE source_id=$1 AND delivery_key=$2`, id, "invitation:resend:"+race[0].accepted.RequestID).Scan(&third))
	s.runUntil(t, s.client, `SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1`, third)
	if _, ok := s.mailSrv.byKey(third); !ok || third == first || third == second || s.mailSrv.callsFor(third) != 1 || s.mailSrv.callsTotal() != calls+1 {
		t.Fatal("new resend must add exactly one independent send")
	}
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '60 seconds'")
	race = s.concurrentResends(t, actor, id, [2]string{uuid.New().String(), uuid.New().String()})
	if !errors.Is(race[1].err, svc.ErrResendLimited) || race[1].accepted != (svc.ResendAccepted{}) {
		t.Fatalf("different keys = %+v", race)
	}
	s.assertSQL(t, `SELECT (SELECT count(*) FROM app.request_receipt)=4
		AND (SELECT count(*) FROM app.mail_deliveries)=4 AND (SELECT count(*) FROM app.river_job)=2`)
	s.exec(t, "UPDATE app.invitation_resends SET requested_at=clock_timestamp()-interval '60 seconds'")
	s.lostResendCommit(t, service, actor, id)
	s.exec(t, "UPDATE app.invitations SET access_revoked=true")
	requireRefusal(actor, key, id, svc.ErrReplayDenied)
	requireRefusal(actor, key, missingID, svc.ErrReplayDenied)
	requireRefusal(actor, uuid.New().String(), id, svc.ErrForbidden)
	s.runUntil(t, s.client, `SELECT count(*)=2 AND bool_and(status='cancelled' AND last_error_code='revoked')
		FROM app.mail_deliveries WHERE delivery_id NOT IN ($1,$2,$3)`, first, second, third)
	if s.mailSrv.callsTotal() != calls+1 {
		t.Fatal("revoked invitation contacted provider")
	}
}

type resendResult struct {
	accepted svc.ResendAccepted
	outcome  idempotency.Outcome
	err      error
}

func resendService(t *testing.T, pool *pgxpool.Pool, actor svc.Actor) *svc.ServiceContext {
	t.Helper()
	opened, err := svc.WithMail(producer.Attach, false).Open(pool)
	check(t, err)
	cleanupResources(t, opened.Close)
	check(t, pool.Ping(t.Context()))
	service, err := svc.NewServiceContext(4096, actor.TenantID, opened.Service())
	check(t, err)
	return service
}

func (s *dispatchSuite) concurrentResends(t *testing.T, actor svc.Actor, id string, keys [2]string) [2]resendResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	misses := make(chan struct{}, 2)
	start := make(chan struct{})
	var results [2]resendResult
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for i, k := range keys {
		pool := newSingleSlot(t, s.cluster.Config("invitations_app"), &ownershipTracer{onLookupMiss: func() {
			misses <- struct{}{}
			select {
			case <-start:
			case <-ctx.Done():
			}
		}})
		service := resendService(t, pool, actor)
		workers.Go(func() {
			results[i].accepted, results[i].outcome, results[i].err = service.Resend(ctx, actor, k, id)
		})
	}
	for range keys {
		select {
		case <-misses:
		case <-ctx.Done():
			t.Fatal("both requests must observe a missing receipt")
		}
	}
	close(start)
	workers.Wait()
	if results[1].outcome == idempotency.OutcomeCreated {
		results[0], results[1] = results[1], results[0]
	}
	if results[0].outcome != idempotency.OutcomeCreated {
		t.Fatalf("no creation: %+v", results)
	}
	return results
}

func (s *dispatchSuite) lostResendCommit(t *testing.T, service *svc.ServiceContext, actor svc.Actor, id string) {
	t.Helper()
	ctx := t.Context()
	gate := s.cluster.Gate(t, "invitations_app")
	pool := newSingleSlot(t, gate.Config, &ownershipTracer{commitHook: gate.Hold})
	gated := resendService(t, pool, actor)
	k := uuid.New().String()
	var lost resendResult
	var worker sync.WaitGroup
	worker.Go(func() { lost.accepted, lost.outcome, lost.err = gated.Resend(ctx, actor, k, id) })
	defer func() {
		gate.Drop()
		worker.Wait()
	}()
	gate.Wait(t)
	var requestID string
	check(t, s.admin.QueryRow(ctx, `SELECT response->>'request_id' FROM app.request_receipt
		WHERE operation='invitations.resend' AND idempotency_key=$1`, k).Scan(&requestID))
	gate.Drop()
	worker.Wait()
	if !errors.Is(lost.err, postgres.ErrCommitUnknown) || lost.accepted != (svc.ResendAccepted{}) {
		t.Fatalf("lost response = %+v", lost)
	}
	got, outcome, err := service.Resend(ctx, actor, k, id)
	if err != nil || outcome != idempotency.OutcomeReplayed || got.RequestID != requestID || got.InvitationID != id {
		t.Fatalf("recovered %+v, %s, %v, want request %s", got, outcome, err, requestID)
	}
}
