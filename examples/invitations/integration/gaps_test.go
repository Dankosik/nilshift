//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/invitations/jobs/delivery"
	"example.com/backend/examples/invitations/jobs/webhooks/recovery"
	"example.com/backend/examples/invitations/jobs/webhooks/worker"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestResendGaps(t *testing.T) {
	ctx := t.Context()
	s := newWebhookFlow(t)
	recipients, err := s.source.Open()
	check(t, err)
	cfg := worker.Config{Config: resendworker.Config{Mail: s.mailSrv.config("Invitations <no-reply@example.test>")}, Source: s.source}
	cfg.Mail.RequestTimeoutMillis = 6500
	tracker := delivery.Tracker{Recipients: recipients, Client: newResendClient(t, cfg.Mail)}
	reader := pgtest.DiagnosticReader(t, s.admin, "resend_gaps.sql")
	first := s.createInvitation(t, uuid.New().String(), trackedRecipient)
	second := s.createInvitation(t, uuid.New().String(), trackedRecipient)
	late := s.createInvitation(t, uuid.New().String(), trackedRecipient)
	lost := s.createInvitation(t, uuid.New().String(), trackedRecipient)
	s.exec(t, `UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1`, lost)
	s.mailSrv.queue(lost, stubMailAction{dropAfterAccept: true})
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error { return worker.Run(ctx, s.pool, cfg) })
	awaitSQLOrDone(t, ctx, s.admin, done, runErr, 15*time.Second, 25*time.Millisecond, `SELECT count(*)=3 AND EXISTS(
		SELECT FROM app.river_job WHERE args->>'delivery_id'=$1 AND state='discarded')
		FROM app.mail_deliveries WHERE status='sent'`, lost)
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
	g := ingest.Gap{SourceID: tracker.Recipients.SourceID(), Start: time.Now().Add(-time.Hour), End: time.Now().Add(time.Minute)}
	remaining := func(n int) {
		t.Helper()
		expect(t, reader, `SELECT count(*)=$1 FROM diagnostics.resend_gaps WHERE source_id=$2 AND authorized_at<$3 AND NOT delivered`, n, g.SourceID, g.End)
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
	otherSource := s.source
	otherSource.SourceID = wrong.SourceID
	other := tracker
	other.Recipients, err = otherSource.Open()
	check(t, err)
	if _, err := recovery.Reconcile(ctx, s.pool, other, wrong, first); !errors.Is(err, delivery.ErrUnconfirmed) || s.mailSrv.callsTotal() != before {
		t.Fatal("another source could use this delivery binding")
	}
	remaining(4)
	expect(t, reader, `SELECT needs_binding AND NOT held FROM diagnostics.resend_gaps WHERE delivery_id=$1`, lost)
	if _, err := recovery.Reconcile(ctx, s.pool, tracker, g, lost); !errors.Is(err, delivery.ErrUnconfirmed) || s.mailSrv.callsTotal() != before {
		t.Fatal("looked up or reconstructed an email ID without evidence")
	}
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
	remaining(3)
	setEvent(second, "delivered")
	confirm(first, delivery.AlreadyApplied)
	confirm(second, delivery.Applied)
	remaining(2)
	s.assertSQL(t, `SELECT count(*)=2 AND count(delivered_at)=0 AND NOT EXISTS(TABLE app.webhook_events) FROM app.mail_delivered`)
	setEvent(late, "delivered")
	message, ok := s.mailSrv.byKey(late)
	if !ok {
		t.Fatal("missing delayed email")
	}
	g.EventID = "msg_late_delivery"
	var wait func() error
	func() {
		s.mailSrv.mu.Lock()
		defer s.mailSrv.mu.Unlock()
		calls := s.mailSrv.callsTotal()
		queryDone, queryErr, _ := startBackground(t, ctx, func(ctx context.Context) error {
			d, err := recovery.Reconcile(ctx, s.pool, tracker, g, late)
			if err == nil && d.Outcome != delivery.AlreadyApplied {
				return errors.New("inquiry missed the earlier signed delivery")
			}
			return err
		})
		wait = queryErr
		awaitCondOrDone(t, ctx, "in-flight status inquiry", queryDone, queryErr, func() bool { return s.mailSrv.callsTotal() > calls })
		s.delivered(t, g.EventID, late, message.ID, trackedRecipient)
		awaitSQLOrDone(t, ctx, s.admin, done, runErr, 5*time.Second, 25*time.Millisecond, `SELECT EXISTS(
			SELECT FROM app.webhook_events WHERE provider_event_id=$1 AND outcome='applied' AND reference=$2)`, g.EventID, late)
	}()
	check(t, wait())
	if _, err := recovery.Reconcile(ctx, s.pool, tracker, g, late); !errors.Is(err, ingest.ErrReceived) {
		t.Fatalf("existing receipt was not handed to redrive: %v", err)
	}
	wrong.EventID = g.EventID
	if _, err := recovery.Reconcile(ctx, s.pool, other, wrong, late); !errors.Is(err, delivery.ErrUnconfirmed) {
		t.Fatalf("receipt crossed sources: %v", err)
	}
	g.EventID = ""
	confirm(late, delivery.AlreadyApplied)
	remaining(1)
	s.assertSQL(t, `SELECT count(*)=3 AND count(delivered_at)=1 AND (SELECT count(*) FROM app.webhook_events)=1 FROM app.mail_delivered`)
	check(t, stop())
	for _, id := range []string{first, second, late, lost} {
		if s.mailSrv.callsFor(id) != 1 {
			t.Fatal("recovery repeated a send")
		}
	}
}
