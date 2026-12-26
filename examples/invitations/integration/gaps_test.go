//go:build integration

package integration_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/invitations/jobs/delivery"
	"example.com/backend/examples/invitations/jobs/webhooks"
	"example.com/backend/examples/invitations/jobs/webhooks/recovery"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestResendGaps(t *testing.T) {
	ctx := t.Context()
	s, tracker := trackedDispatch(t)
	opts := webhooks.Migrations()
	opts.Config = s.cluster.Config("invitations_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	reader := pgtest.DiagnosticReader(t, s.admin, "resend_gaps.sql")
	first := s.createInvitation(t, uuid.New().String(), trackedRecipient)
	second := s.createInvitation(t, uuid.New().String(), trackedRecipient)
	s.runUntil(t, s.client, `SELECT count(*)=2 FROM app.mail_deliveries WHERE status='sent'`)
	setEvent := func(id, event string) {
		t.Helper()
		msg, ok := s.mailSrv.byKey(id)
		if !ok {
			t.Fatal("missing acceptance")
		}
		msg.LastEvent = event
		s.mailSrv.mu.Lock()
		s.mailSrv.accepted[id] = msg
		s.mailSrv.mu.Unlock()
	}
	setEvent(first, "delivered")
	setEvent(second, "opened")
	g := ingest.Gap{SourceID: tracker.Recipients.SourceID(), Start: time.Now().Add(-time.Hour), End: time.Now().Add(time.Minute)}
	remaining := func(n int) {
		t.Helper()
		expect(t, reader, `SELECT count(*)=$1 FROM diagnostics.resend_gaps WHERE source_id=$2 AND authorized_at<$3`, n, g.SourceID, g.End)
	}
	before := s.mailSrv.callsTotal()
	if _, err := recovery.Reconcile(ctx, s.pool, tracker, g, first); !errors.Is(err, ingest.ErrRestore) {
		t.Fatalf("ordinary recovery allowed before history verification: %v", err)
	}
	g.HistoryVerified = true
	wrong := g
	wrong.SourceID = "resend:test:other"
	if _, err := recovery.Reconcile(ctx, s.pool, tracker, wrong, first); err == nil || s.mailSrv.callsTotal() != before {
		t.Fatal("unverified account reached provider")
	}
	remaining(2)
	confirm := func(id string, want delivery.Outcome) {
		t.Helper()
		d, err := recovery.Reconcile(ctx, s.pool, tracker, g, id)
		check(t, err)
		if d.Outcome != want || d.DeliveryID != id {
			t.Fatalf("got %+v, want %s", d, want)
		}
	}
	confirm(first, delivery.Applied)
	for _, event := range []string{"opened", "clicked"} {
		setEvent(second, event)
		if _, err := recovery.Reconcile(ctx, s.pool, tracker, g, second); !errors.Is(err, delivery.ErrUnconfirmed) {
			t.Fatalf("inferred delivery from %s: %v", event, err)
		}
	}
	unavailable := tracker
	stub := startResendStub(t)
	unavailable.Client = newResendClient(t, stub.config("Invitations <no-reply@example.test>"))
	stub.srv.Close()
	if _, err := recovery.Reconcile(ctx, s.pool, unavailable, g, second); err == nil {
		t.Fatal("provider outage silently closed delivery")
	}
	remaining(1)
	setEvent(second, "delivered")
	confirm(first, delivery.AlreadyApplied)
	confirm(second, delivery.Applied)
	remaining(0)
	s.assertSQL(t, `SELECT count(*)=2 AND count(delivered_at)=0 AND NOT EXISTS(TABLE app.webhook_events) FROM app.mail_delivered`)
	if s.mailSrv.callsFor(first) != 1 || s.mailSrv.callsFor(second) != 1 {
		t.Fatal("recovery repeated a send")
	}
}
