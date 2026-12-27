//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/jobs/webhooks"
	"example.com/backend/examples/invitations/notice"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	delivery "example.com/backend/internal/platform/resenddelivery"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
	"example.com/backend/tests/fixtures/pgtest"
)

func trackDeliveries(t *testing.T, s *dispatchSuite) migrate.Options {
	t.Helper()
	opts := webhooks.Migrations()
	opts.Config = s.cluster.Config("invitations_migrator")
	n, err := migrate.Run(t.Context(), opts)
	check(t, err)
	if n != 4 {
		t.Fatal("expected additive tracking and webhook migrations")
	}
	return opts
}

func TestResendDeliveryAccess(t *testing.T) {
	s := newDispatchSuite(t)
	s.assertSQL(t, "SELECT to_regclass('app.resend_attempts') IS NULL")
	opts := trackDeliveries(t, s)
	s.exec(t, "REVOKE INSERT ON app.mail_delivered FROM invitations_worker")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("missing delivery grant accepted: %v", err)
	}
	s.exec(t, "GRANT INSERT ON app.mail_delivered TO invitations_worker")
	s.exec(t, "GRANT SELECT ON app.resend_attempts TO invitations_app")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("unexpected app read access accepted: %v", err)
	}
	s.exec(t, "REVOKE SELECT ON app.resend_attempts FROM invitations_app")
	s.exec(t, "GRANT UPDATE(request_witness) ON app.resend_attempts TO invitations_worker")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("mutable request evidence accepted: %v", err)
	}
	s.exec(t, "REVOKE UPDATE(request_witness) ON app.resend_attempts FROM invitations_worker")
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
}

const trackedRecipient = "track-canary@example.test"

type trackedDispatch struct {
	*dispatchSuite
	local delivery.Local
	cfg   delivery.Config
}

func newTrackedDispatch(t *testing.T) (*trackedDispatch, delivery.Tracker) {
	t.Helper()
	s := newDispatchSuite(t)
	trackDeliveries(t, s)
	keyFile := t.TempDir() + "/recipient"
	check(t, os.WriteFile(keyFile, bytes.Repeat([]byte{1}, 32), 0o600))
	source := resendhook.Source{SourceID: "resend:test:invitations", RecipientKeyFiles: map[string]string{"v1": keyFile}}
	r, err := source.Open()
	check(t, err)
	tracker := delivery.Tracker{Recipients: r, Retrieve: s.client.Retrieve}
	return &trackedDispatch{dispatchSuite: s, local: trackedMail, cfg: trackedWorkerConfig(t, s, source)}, tracker
}

func (s *trackedDispatch) runUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	s.awaitDispatch(t, func(ctx context.Context) error {
		return s.local.Run(ctx, s.pool, s.cfg)
	}, cond, args...)
}

func signedDelivery(t *testing.T, tracker delivery.Tracker, id, emailID, to string) resendhook.Notice {
	t.Helper()
	key := []byte("test endpoint signing key")
	e, err := resendhook.New(tracker.Recipients, "whsec_"+base64.StdEncoding.EncodeToString(key))
	check(t, err)
	var tags string
	if id != "" {
		tags = fmt.Sprintf(`,"tags":{"delivery_id":%q}`, id)
	}
	body := fmt.Appendf(nil, `{"type":"email.delivered","created_at":"2026-02-22T23:41:12.126Z","data":{"email_id":%q,"to":[%q],"subject":"delivery subject canary"%s}}`, emailID, to, tags)
	n, err := e.Verify(svixtest.Headers(key, "msg_"+uuid.New().String(), time.Now(), body), body)
	check(t, err)
	return n
}

func applyNotice(t *testing.T, s *dispatchSuite, tracker delivery.Tracker, n resendhook.Notice, mode delivery.BindingMode, want delivery.Outcome) delivery.Decision {
	t.Helper()
	ctx := t.Context()
	o, err := tracker.Prepare(ctx, s.pool, n.SourceID, n.Delivery, mode)
	check(t, err)
	var d delivery.Decision
	check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		d, err = o.Apply(ctx, tx)
		return err
	}))
	if d.Outcome != want || ((want == delivery.Blocked || want == delivery.Waiting) && d.Reason == "") {
		t.Fatalf("delivery decision %+v, want %v", d, want)
	}
	return d
}

func lostReply(t *testing.T, s *trackedDispatch, invite string) (string, string) {
	t.Helper()
	id := s.createInvitation(t, invite, trackedRecipient)
	s.exec(t, `UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1`, id)
	s.mailSrv.queue(id, stubMailAction{dropAfterAccept: true})
	s.runUntil(t, `SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
	msg, ok := s.mailSrv.byKey(id)
	if !ok || s.mailSrv.callsFor(id) != 1 {
		t.Fatal("expected a single acceptance")
	}
	return id, msg.ID
}

func resumeDispatch(t *testing.T, s *trackedDispatch, id string) {
	t.Helper()
	s.exec(t, `UPDATE app.river_job SET state='available', finalized_at=NULL, scheduled_at=now(), max_attempts=2
		WHERE args->>'delivery_id'=$1`, id)
	s.runUntil(t, `SELECT attempt=2 AND state IN ('completed','discarded','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
	if s.mailSrv.callsFor(id) != 1 {
		t.Fatal("retried a held or completed delivery")
	}
}

func reportDeliveredAs(t *testing.T, s *dispatchSuite, id, tagID string) string {
	t.Helper()
	s.mailSrv.mu.Lock()
	defer s.mailSrv.mu.Unlock()
	message := s.mailSrv.accepted[id]
	for i, tag := range message.Tags {
		if tag.Name == "delivery_id" {
			message.Tags[i].Value = tagID
			message.LastEvent = "delivered"
			s.mailSrv.accepted[id] = message
			return message.ID
		}
	}
	t.Fatal("missing delivery tag")
	return ""
}

func TestResendDeliveryFacts(t *testing.T) {
	s, tracker := newTrackedDispatch(t)
	reader := pgtest.DiagnosticReader(t, s.admin, "resend_gaps.sql")
	for _, conflict := range []bool{false, true} {
		t.Run(fmt.Sprintf("early evidence with conflicting reply %t", conflict), func(t *testing.T) {
			id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
			accepted, release := make(chan string, 1), make(chan string, 1)
			s.mailSrv.queue(id, stubMailAction{accepted: accepted, release: release})
			cfg := s.cfg
			cfg.Mail.RequestTimeoutMillis = 7000
			cfg.MaxWorkers = 1
			done, runErr, stop := startBackground(t, t.Context(), func(ctx context.Context) error {
				return s.local.Run(ctx, s.pool, cfg)
			})
			var emailID string
			select {
			case emailID = <-accepted:
			case <-done:
				t.Fatalf("mail worker exited: %v", runErr())
			case <-time.After(15 * time.Second):
				t.Fatal("provider never reached")
			}
			n := signedDelivery(t, tracker, id, emailID, trackedRecipient)
			applyNotice(t, s.dispatchSuite, tracker, n, delivery.AwaitBinding, delivery.Waiting)
			applyNotice(t, s.dispatchSuite, tracker, n, delivery.VerifyMissingBinding, delivery.Applied)
			s.assertSQL(t, `SELECT d.status='sent' AND d.provider_message_id=$2 AND j.state='running'
				FROM app.mail_deliveries d JOIN app.mail_delivered USING(delivery_id)
				JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text WHERE d.delivery_id=$1`, id, emailID)
			reply := emailID
			if conflict {
				reply = uuid.New().String()
			}
			release <- reply
			awaitSQLOrDone(t, t.Context(), s.admin, done, runErr, 15*time.Second, 15*time.Millisecond,
				`SELECT state='completed' FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
			check(t, stop())
			s.assertSQL(t, `SELECT d.provider_message_id=$2 AND coalesce(a.hold_reason,'')=$3
				FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
				JOIN app.mail_delivered USING(delivery_id) WHERE d.delivery_id=$1`, id, emailID, map[bool]string{true: "send_conflict"}[conflict])
			expect(t, reader, `SELECT count(*)=$2 AND count(*) FILTER(WHERE held AND delivered AND NOT needs_binding)=$2
				FROM diagnostics.resend_gaps WHERE delivery_id=$1`, id, map[bool]int{true: 1}[conflict])
			if s.mailSrv.callsFor(id) != 1 {
				t.Fatal("resent an accepted invitation")
			}
		})
	}
	assertBothHeld := func(t *testing.T, a, b string) {
		t.Helper()
		s.assertSQL(t, `SELECT count(*) FILTER (WHERE hold_reason='tag_conflict')=2 AND count(f.delivery_id)=0
			FROM app.resend_attempts a LEFT JOIN app.mail_delivered f USING(delivery_id)
			WHERE a.delivery_id IN ($1,$2)`, a, b)
	}
	t.Run("conflicting tag holds pending delivery", func(t *testing.T) {
		a := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.runUntil(t, `SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1`, a)
		msg, ok := s.mailSrv.byKey(a)
		if !ok {
			t.Fatal("no acceptance")
		}
		b, _ := lostReply(t, s, uuid.New().String())
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, b, msg.ID, trackedRecipient), delivery.VerifyMissingBinding, delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, a, msg.ID, trackedRecipient), delivery.VerifyMissingBinding, delivery.Blocked)
		resumeDispatch(t, s, b)
		assertBothHeld(t, a, b)
	})
	t.Run("conflicting lookup holds both unbound deliveries", func(t *testing.T) {
		a, _ := lostReply(t, s, uuid.New().String())
		b, emailB := lostReply(t, s, uuid.New().String())
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, a, emailB, trackedRecipient), delivery.VerifyMissingBinding, delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, b, emailB, trackedRecipient), delivery.VerifyMissingBinding, delivery.Blocked)
		assertBothHeld(t, a, b)
	})
	t.Run("conflicting lookup survives late binding", func(t *testing.T) {
		id, emailID := lostReply(t, s, uuid.New().String())
		reportDeliveredAs(t, s.dispatchSuite, id, uuid.New().String())
		n := signedDelivery(t, tracker, id, emailID, trackedRecipient)
		ctx := t.Context()
		o, err := tracker.Prepare(ctx, s.pool, n.SourceID, n.Delivery, delivery.VerifyMissingBinding)
		check(t, err)
		s.exec(t, `UPDATE app.river_job SET state='available', finalized_at=NULL, scheduled_at=now(), max_attempts=2
			WHERE args->>'delivery_id'=$1`, id)
		s.runUntil(t, `SELECT status='sent' AND provider_message_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1`, id, emailID)
		var d delivery.Decision
		check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			d, err = o.Apply(ctx, tx)
			return err
		}))
		if d.Outcome != delivery.Blocked || d.Reason != "tag_conflict" {
			t.Fatalf("late binding overrode conflicting evidence: %+v", d)
		}
		s.assertSQL(t, `SELECT hold_reason='tag_conflict' AND NOT EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1)
			FROM app.resend_attempts WHERE delivery_id=$1`, id)
	})
	t.Run("conflicting lookup on delivery status", func(t *testing.T) {
		id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.runUntil(t, `SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		other, _ := lostReply(t, s, uuid.New().String())
		emailID := reportDeliveredAs(t, s.dispatchSuite, id, other)
		ctx := t.Context()
		o, err := tracker.PrepareStatus(ctx, id, emailID)
		check(t, err)
		check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			_, err := o.Apply(ctx, tx)
			return err
		}))
		assertBothHeld(t, id, other)
	})
	t.Run("proof requires account recipient and API", func(t *testing.T) {
		id, emailID := lostReply(t, s, uuid.New().String())
		n := signedDelivery(t, tracker, id, emailID, trackedRecipient)
		foreign := n
		foreign.SourceID = "resend:other"
		applyNotice(t, s.dispatchSuite, tracker, foreign, delivery.VerifyMissingBinding, delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, "", emailID, trackedRecipient), delivery.VerifyMissingBinding, delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, id, emailID, "other@example.test"), delivery.VerifyMissingBinding, delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, id, uuid.New().String(), trackedRecipient), delivery.VerifyMissingBinding, delivery.Blocked)
		s.assertSQL(t, `SELECT provider_message_id IS NULL AND NOT EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1)
			FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		resumeDispatch(t, s, id)
	})
	t.Run("API unavailable holds new sends until recovery", func(t *testing.T) {
		id, emailID := lostReply(t, s, uuid.New().String())
		n := signedDelivery(t, tracker, id, emailID, trackedRecipient)
		unavailable := tracker
		cfg := s.mailSrv.config("Invitations <no-reply@example.test>")
		cfg.BaseURL = "https://" + freeAddress(t)
		unavailable.Retrieve = newResendClient(t, cfg).Retrieve
		applyNotice(t, s.dispatchSuite, unavailable, n, delivery.VerifyMissingBinding, delivery.Waiting)
		resumeDispatch(t, s, id)
		applyNotice(t, s.dispatchSuite, tracker, n, delivery.VerifyMissingBinding, delivery.Applied)
		s.assertSQL(t, `SELECT status='sent' AND provider_message_id=$2 AND hold_reason IS NULL
			FROM app.mail_deliveries JOIN app.resend_attempts USING(delivery_id) WHERE delivery_id=$1`, id, emailID)
	})
	t.Run("rotation preserves original request and key", func(t *testing.T) {
		id, emailID := lostReply(t, s, uuid.New().String())
		retry := *s
		keyFile := t.TempDir() + "/recipient-v2"
		check(t, os.WriteFile(keyFile, bytes.Repeat([]byte{2}, 32), 0o600))
		retry.cfg.Source.RecipientKeyFiles = map[string]string{"v1": s.cfg.Source.RecipientKeyFiles["v1"], "v2": keyFile}
		rotated := tracker
		var err error
		rotated.Recipients, err = retry.cfg.Source.Open()
		check(t, err)
		s.exec(t, `UPDATE app.river_job SET state='available', finalized_at=NULL, scheduled_at=now(), max_attempts=2
			WHERE args->>'delivery_id'=$1`, id)
		retry.runUntil(t, `SELECT status='sent' AND provider_message_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1`, id, emailID)
		if s.mailSrv.callsFor(id) != 2 {
			t.Fatal("lost original delivery key on retry")
		}
		applyNotice(t, s.dispatchSuite, rotated, signedDelivery(t, tracker, id, emailID, trackedRecipient), delivery.AwaitBinding, delivery.Applied)
	})
	t.Run("recipient changed after lost reply", func(t *testing.T) {
		invite := uuid.New().String()
		id, _ := lostReply(t, s, invite)
		s.exec(t, `UPDATE app.invitations SET email='updated@example.test' WHERE id=$1`, invite)
		resumeDispatch(t, s, id)
		s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='recipient_changed' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
	})
	t.Run("legacy attempt lacks request evidence", func(t *testing.T) {
		id, _ := lostReply(t, s, uuid.New().String())
		s.exec(t, `UPDATE app.resend_attempts SET request_witness=NULL WHERE delivery_id=$1`, id)
		resumeDispatch(t, s, id)
		s.assertSQL(t, `SELECT hold_reason='missing_request' FROM app.resend_attempts WHERE delivery_id=$1`, id)
	})
	t.Run("cancelled after acceptance", func(t *testing.T) {
		invite := uuid.New().String()
		id, emailID := lostReply(t, s, invite)
		s.exec(t, `UPDATE app.invitations SET access_revoked=true WHERE id=$1`, invite)
		resumeDispatch(t, s, id)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, id, emailID, trackedRecipient), delivery.VerifyMissingBinding, delivery.Applied)
		s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='revoked' AND provider_message_id=$2
			FROM app.mail_deliveries JOIN app.mail_delivered USING(delivery_id) WHERE delivery_id=$1`, id, emailID)
	})
	t.Run("deadline and idempotency window", func(t *testing.T) {
		id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.exec(t, `UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1`, id)
		s.runUntil(t, `SELECT status='cancelled' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		s.assertSQL(t, `SELECT NOT EXISTS(SELECT FROM app.resend_attempts WHERE delivery_id=$1)`, id)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, id, uuid.New().String(), trackedRecipient), delivery.VerifyMissingBinding, delivery.Blocked)
		if s.mailSrv.callsFor(id) != 0 {
			t.Fatal("expired mail sent")
		}
		old, _ := lostReply(t, s, uuid.New().String())
		s.exec(t, `UPDATE app.resend_attempts SET authorized_at=now()-interval '24 hours' WHERE delivery_id=$1`, old)
		resumeDispatch(t, s, old)
		s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='expired' AND send_by>now() FROM app.mail_deliveries WHERE delivery_id=$1`, old)
	})
	t.Run("distinct commands", func(t *testing.T) {
		ctx := t.Context()
		invite := uuid.New().String()
		first := s.createInvitation(t, invite, trackedRecipient)
		check(t, postgres.Transact(ctx, s.app, func(tx pgx.Tx) error {
			return s.enqueue(ctx, tx, notice.Resend(invite, uuid.New().String()))
		}))
		var second string
		check(t, s.admin.QueryRow(ctx, `SELECT delivery_id FROM app.mail_deliveries WHERE source_id=$1 AND delivery_id<>$2`, invite, first).Scan(&second))
		s.runUntil(t, `SELECT count(*)=2 FROM app.mail_deliveries WHERE source_id=$1 AND status='sent'`, invite)
		before := s.mailSrv.callsTotal()
		for _, id := range []string{first, second} {
			msg, ok := s.mailSrv.byKey(id)
			if !ok {
				t.Fatal("missing provider acceptance")
			}
			for i, tag := range []string{"", id} {
				n := signedDelivery(t, tracker, tag, msg.ID, trackedRecipient)
				if d := applyNotice(t, s.dispatchSuite, tracker, n, delivery.VerifyMissingBinding, []delivery.Outcome{delivery.Applied, delivery.AlreadyApplied}[i]); d.DeliveryID != id {
					t.Fatal("event linked to wrong delivery")
				}
			}
			s.assertSQL(t, `SELECT b.email_id=$2 AND d.provider_message_id=$2 AND d.status='sent'
				AND f.delivered_at='2026-02-22T23:41:12.126Z' AND d.attempt_count=1
				FROM app.mail_deliveries d JOIN app.resend_bindings b USING(delivery_id)
				JOIN app.mail_delivered f USING(delivery_id) WHERE d.delivery_id=$1`, id, msg.ID)
		}
		if before != s.mailSrv.callsTotal() {
			t.Fatal("bound delivery queried provider")
		}
	})
	t.Run("lost reply fails on changed payload", func(t *testing.T) {
		id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.mailSrv.queue(id, stubMailAction{dropAfterAccept: true})
		drift := *s
		changed := trackedMail
		changed.PrepareTx = func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
			p, err := trackedMail.PrepareTx(ctx, tx, d)
			if _, accepted := s.mailSrv.byKey(d.ID); accepted {
				p = p.WithReplyTo("changed@example.test")
			}
			return p, err
		}
		drift.local = changed
		drift.runUntil(t, `SELECT status='cancelled' AND provider_message_id IS NULL FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		m, ok := s.mailSrv.byKey(id)
		if !ok || s.mailSrv.callsFor(id) != 1 {
			t.Fatal("sent a different request under the original key")
		}
		n := signedDelivery(t, tracker, id, m.ID, trackedRecipient)
		ctx := t.Context()
		o, err := tracker.Prepare(ctx, s.pool, n.SourceID, n.Delivery, delivery.VerifyMissingBinding)
		check(t, err)
		rollback := errors.New("rollback")
		err = postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			d, err := o.AssessAndRecordHoldsTx(ctx, tx)
			if err != nil {
				return err
			}
			if d.Outcome != delivery.Ready {
				return errors.New("expected a safe redrive")
			}
			var clean bool
			if err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.resend_bindings WHERE delivery_id=$1)`, id).Scan(&clean); err != nil {
				return err
			}
			if !clean {
				return errors.New("inspection bound an email")
			}
			d, err = o.Apply(ctx, tx)
			if err != nil {
				return err
			}
			if d.Outcome != delivery.Applied {
				return errors.New("expected recovery")
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("expected rollback, got %v", err)
		}
		s.assertSQL(t, `SELECT provider_message_id IS NULL AND NOT EXISTS(SELECT FROM app.resend_bindings WHERE delivery_id=$1)
			AND NOT EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1) FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		applyNotice(t, s.dispatchSuite, tracker, n, delivery.VerifyMissingBinding, delivery.Applied)
		check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			d, err := o.AssessAndRecordHoldsTx(ctx, tx)
			if err == nil && d.Outcome != delivery.AlreadyApplied {
				return errors.New("duplicate redrive allowed")
			}
			return err
		}))
		s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='request_changed' AND provider_message_id=$2 AND attempt_count=1
			FROM app.mail_deliveries JOIN app.mail_delivered USING(delivery_id) WHERE delivery_id=$1`, id, m.ID)
	})
	t.Run("status only", func(t *testing.T) {
		ctx := t.Context()
		id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.runUntil(t, `SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		m, ok := s.mailSrv.byKey(id)
		if !ok {
			t.Fatal("not accepted")
		}
		m.LastEvent = "delivered"
		s.mailSrv.mu.Lock()
		s.mailSrv.accepted[id] = m
		s.mailSrv.mu.Unlock()
		o, err := tracker.PrepareStatus(ctx, id, m.ID)
		check(t, err)
		check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			d, err := o.Apply(ctx, tx)
			if err == nil && (d.Outcome != delivery.Applied || d.DeliveryID != id) {
				return errors.New("unmatched status")
			}
			return err
		}))
		s.assertSQL(t, `SELECT delivered_at IS NULL FROM app.mail_delivered WHERE delivery_id=$1`, id)
	})
	t.Run("redaction", func(t *testing.T) {
		var stored string
		check(t, s.admin.QueryRow(t.Context(), `SELECT jsonb_agg(a)::text FROM app.resend_attempts a`).Scan(&stored))
		for _, canary := range []string{trackedRecipient, "delivery subject canary", s.mailSrv.apiKey} {
			if strings.Contains(stored+s.logs.String(), canary) {
				t.Fatal("delivery information disclosed")
			}
		}
	})
}
