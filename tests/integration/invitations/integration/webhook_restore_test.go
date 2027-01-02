//go:build integration

package integration_test

import (
	"errors"
	"testing"
	"uuid"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	delivery "example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/jobs/producer"
	"example.com/backend/tests/integration/invitations/jobs/webhooks"
)

func testMailIndependentRestore(t *testing.T, cluster *pgtest.Cluster) {
	ctx := t.Context()
	s, tracker := newTrackedDispatchOn(t, cluster)
	opts := webhooks.Migrations()
	opts.Config = s.cluster.Config("invitations_migrator")
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	s.exec(t, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, actor.TenantID, actor.PrincipalID)
	before := s.cluster.Snapshot(t, "invitations")
	service, resources := openProfile(t, s.app, svc.WithMail(producer.Attach))
	createKey, resendKey := uuid.New().String(), uuid.New().String()
	invite, _, err := service.Create(ctx, actor, createKey, svc.Invite{Email: trackedRecipient})
	check(t, err)
	req := svc.ResendRequest{InvitationID: invite.ID}
	for _, invalid := range []struct {
		service svc.Invitations
		actor   svc.Actor
		req     svc.ResendRequest
	}{
		{svc.Invitations{DB: s.app}, actor, req},
		{service, svc.Actor{}, req},
		{service, actor, svc.ResendRequest{}},
	} {
		if got, err := invalid.service.Resend(ctx, invalid.actor, resendKey, invalid.req); !errors.Is(err, svc.ErrForbidden) || got.Status() != 0 {
			t.Fatalf("invalid resend returned %+v %v", got, err)
		}
	}
	s.exec(t, "REVOKE INSERT (args) ON app.river_job FROM invitations_app")
	if got, err := service.Resend(ctx, actor, resendKey, req); !errors.Is(err, command.ErrEffectFailed) || !postgres.IsInsufficientPrivilege(err) || got != (command.Result[svc.ResendAccepted]{}) {
		t.Fatalf("failed resend lost its enqueue error or returned an ID: %+v %v", got, err)
	}
	expect(t, s.admin, `SELECT NOT EXISTS(TABLE app.invitation_resends)
		AND (SELECT count(*) FROM app.request_receipt)=1 AND (SELECT count(*) FROM app.mail_deliveries)=1
		AND (SELECT count(*) FROM app.river_job)=1`)
	s.exec(t, "GRANT INSERT (args) ON app.river_job TO invitations_app")
	resend, err := service.Resend(ctx, actor, resendKey, req)
	check(t, err)
	if resend.Replayed() || resend.Status() != 202 || resend.Body().InvitationID != invite.ID {
		t.Fatal("expected a new acceptance for the original invitation after rollback")
	}
	s.runUntil(t, `SELECT (SELECT count(*)=2 AND bool_and(status='sent') FROM app.mail_deliveries)
		AND count(*)=2 AND bool_and(state='completed') FROM app.river_job`)
	keys := []string{"invitation:" + invite.ID, "invitation:resend:" + resend.Body().RequestID}
	var ids [2]string
	for i, key := range keys {
		check(t, s.admin.QueryRow(ctx, "SELECT delivery_id FROM app.mail_deliveries WHERE delivery_key=$1", key).Scan(&ids[i]))
		m, ok := s.mailSrv.byKey(ids[i])
		if !ok {
			t.Fatal("provider did not accept original delivery")
		}
		if i == 0 {
			applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, ids[i], m.ID, trackedRecipient), delivery.Applied)
		}
	}
	after := s.cluster.Snapshot(t, "invitations")
	cleanup, cancel := cleanupCtx(t)
	check(t, resources.Close(cleanup))
	cancel()
	check(t, s.app.Ping(ctx))
	s.pool.Close()
	s.app.Close()
	check(t, s.admin.Close(ctx))

	before()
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
			WHERE d.delivery_id=$1`, id, keys[i], invite.ID, m.ID, tracker.Recipients.SourceID())
	}
	expect(t, db, `SELECT count(*)=2 AND bool_and(state='completed') FROM app.river_job`)
	s.pool = openWorkerPool(t, "invitations", s.cluster.Config("invitations_worker"))
	for i, want := range []delivery.Outcome{delivery.AlreadyApplied, delivery.Applied} {
		m, ok := s.mailSrv.byKey(ids[i])
		if !ok {
			t.Fatal("original provider acceptance missing")
		}
		n := signedDelivery(t, tracker, ids[i], m.ID, trackedRecipient)
		applyNotice(t, s.dispatchSuite, tracker, n, want)
		if s.mailSrv.callsFor(ids[i]) != 1 {
			t.Fatal("replay repeated the send")
		}
	}
	service, _ = openProfile(t, openPool(t, "invitations", s.cluster.Config("invitations_app")), svc.WithMail(producer.Attach))
	if got, status, err := service.Create(ctx, actor, createKey, svc.Invite{Email: trackedRecipient}); err != nil || status != idempotency.OutcomeReplayed || got != invite {
		t.Fatalf("lost initial receipt: %s %v", status, err)
	}
	if got, err := service.Resend(ctx, actor, resendKey, req); err != nil || !got.Replayed() || got.Status() != 202 || got.Body() != resend.Body() {
		t.Fatalf("lost resend receipt: %+v %v", got, err)
	}
	expect(t, db, `SELECT (SELECT count(*)=2 FROM app.mail_deliveries)
		AND (SELECT count(*)=2 AND bool_and(state='completed') FROM app.river_job)
		AND count(*)=2 AND count(delivered_at)=2 FROM app.mail_delivered`)
}
