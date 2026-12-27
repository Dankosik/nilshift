//go:build integration

package integration_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/delivery"
	"example.com/backend/examples/invitations/jobs/webhooks"
	"example.com/backend/examples/invitations/jobs/webhooks/recovery"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestMailIndependentRestore(t *testing.T) {
	ctx := t.Context()
	s, tracker := trackedDispatch(t)
	opts := webhooks.Migrations()
	opts.Config = s.cluster.Config("invitations_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	s.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, actor.TenantID, actor.PrincipalID)
	gap := ingest.Gap{SourceID: tracker.Recipients.SourceID(), Start: time.Now()}
	before := s.cluster.Snapshot(t, "invitations")
	service := resendService(t, s.app, actor)
	createKey, resendKey := uuid.New().String(), uuid.New().String()
	invite, _, err := service.Create(ctx, actor, createKey, trackedRecipient)
	check(t, err)
	resend, _, err := service.Resend(ctx, actor, resendKey, invite.ID)
	check(t, err)
	s.runUntil(t, s.client, `SELECT (SELECT count(*)=2 AND bool_and(status='sent') FROM app.mail_deliveries)
		AND count(*)=2 AND bool_and(state='completed') FROM app.river_job`)
	keys := []string{"invitation:" + invite.ID, "invitation:resend:" + resend.RequestID}
	var ids [2]string
	for i, key := range keys {
		check(t, s.admin.QueryRow(ctx, "SELECT delivery_id FROM app.mail_deliveries WHERE delivery_key=$1", key).Scan(&ids[i]))
		m, ok := s.mailSrv.byKey(ids[i])
		if !ok {
			t.Fatal("provider did not accept original delivery")
		}
		if i == 0 {
			applyNotice(t, s, tracker, signedDelivery(t, tracker, ids[i], m.ID, trackedRecipient), delivery.AwaitBinding, delivery.Applied)
		} else {
			m.LastEvent = "delivered"
			s.mailSrv.mu.Lock()
			s.mailSrv.accepted[ids[i]] = m
			s.mailSrv.mu.Unlock()
		}
	}
	after := s.cluster.Snapshot(t, "invitations")
	gap.End = time.Now()
	s.pool.Close()
	s.app.Close()
	check(t, s.admin.Close(ctx))

	before()
	fenced := openWorkerPool(t, "invitations", s.cluster.Config("invitations_worker"))
	for _, id := range ids {
		_, err := recovery.Reconcile(ctx, fenced, tracker, gap, id)
		if !errors.Is(err, ingest.ErrRestore) {
			t.Fatalf("reconciled a missing delivery: %v", err)
		}
		t.Logf("owner=Mail unresolved delivery=%s sends=fenced %v", id, err)
	}
	fenced.Close()
	db := connectConn(t, s.cluster.AdminDSN("invitations"))
	expect(t, db, `SELECT NOT EXISTS(TABLE app.request_receipt) AND NOT EXISTS(TABLE app.mail_deliveries)
		AND NOT EXISTS(TABLE app.mail_delivered) AND NOT EXISTS(TABLE app.river_job)`)
	check(t, db.Close(ctx))
	if s.mailSrv.callsTotal() != 2 {
		t.Fatal("contacted provider during unverified interval")
	}

	after()
	_, err = migrate.Run(ctx, opts)
	check(t, err)
	db = connectConn(t, s.cluster.AdminDSN("invitations"))
	for i, id := range ids {
		m, ok := s.mailSrv.byKey(id)
		if !ok || ids[0] == ids[1] {
			t.Fatal("missing separate provider acceptance for each send")
		}
		expect(t, db, `SELECT d.delivery_key=$2 AND d.source_id=$3 AND d.status='sent'
			AND b.email_id=$4 AND d.provider_message_id=$4 AND b.source_id=$5
			FROM app.mail_deliveries d JOIN app.resend_bindings b USING(delivery_id)
			WHERE d.delivery_id=$1`, id, keys[i], invite.ID, m.ID, gap.SourceID)
	}
	expect(t, db, `SELECT count(*)=2 AND bool_and(state='completed') FROM app.river_job`)
	gap.HistoryVerified = true
	worker := openWorkerPool(t, "invitations", s.cluster.Config("invitations_worker"))
	for i, want := range []delivery.Outcome{delivery.AlreadyApplied, delivery.Applied} {
		got, err := recovery.Reconcile(ctx, worker, tracker, gap, ids[i])
		check(t, err)
		if got.Outcome != want || got.DeliveryID != ids[i] || s.mailSrv.callsFor(ids[i]) != 1 {
			t.Fatalf("restored delivery %d: %+v", i, got)
		}
	}
	service = resendService(t, openPool(t, "invitations", s.cluster.Config("invitations_app")), actor)
	if got, status, err := service.Create(ctx, actor, createKey, trackedRecipient); err != nil || status != idempotency.OutcomeReplayed || got != invite {
		t.Fatalf("lost initial receipt: %s %v", status, err)
	}
	if got, status, err := service.Resend(ctx, actor, resendKey, invite.ID); err != nil || status != idempotency.OutcomeReplayed || got != resend {
		t.Fatalf("lost resend receipt: %s %v", status, err)
	}
	expect(t, db, `SELECT (SELECT count(*)=2 FROM app.mail_deliveries)
		AND (SELECT count(*)=2 AND bool_and(state='completed') FROM app.river_job)
		AND count(*)=2 AND count(delivered_at)=1 AND bool_and((delivery_id=$1)=(delivered_at IS NOT NULL))
		FROM app.mail_delivered`, ids[0])
}
