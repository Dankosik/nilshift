//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/internal/notice"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/examples/invitations/jobs/delivery"
	"example.com/backend/examples/invitations/jobs/deliveryschema"
	"example.com/backend/examples/invitations/jobs/resendhook"
	"example.com/backend/internal/platform/mail/migrate"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
)

func trackDeliveries(t *testing.T, s *dispatchSuite) migrate.Options {
	t.Helper()
	opts := mailmigrate.AppProducer("invitations", invitations.Migrations(), jobs.Migrations())
	opts.Config = s.cluster.Config("invitations_migrator")
	opts.Extra = append(opts.Extra, deliveryschema.Migrations())
	n, err := migrate.Run(t.Context(), opts)
	check(t, err)
	if n != 1 {
		t.Fatal("expected a single additive migration")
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
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
}

const trackedRecipient = "track-canary@example.test"

func trackedDispatch(t *testing.T) (*dispatchSuite, delivery.Tracker) {
	t.Helper()
	s := newDispatchSuite(t)
	trackDeliveries(t, s)
	r, err := resendhook.NewRecipients("resend:test:invitations", map[string][]byte{"v1": bytes.Repeat([]byte{1}, 32)})
	check(t, err)
	tracker := delivery.Tracker{Recipients: r, Client: s.client}
	s.mailWorker = tracker.Outgoing()
	return s, tracker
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

func applyNotice(t *testing.T, s *dispatchSuite, tracker delivery.Tracker, n resendhook.Notice, recoverLost bool, want delivery.Outcome) delivery.Decision {
	t.Helper()
	ctx := t.Context()
	o, err := tracker.Prepare(ctx, s.pool, n.SourceID, n.Delivery, recoverLost)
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

func TestResendDeliveryFacts(t *testing.T) {
	s, tracker := trackedDispatch(t)
	t.Run("distinct commands", func(t *testing.T) {
		ctx := t.Context()
		invite := uuid.New().String()
		first := s.createInvitation(t, invite, trackedRecipient)
		check(t, postgres.Transact(ctx, s.app, func(tx pgx.Tx) error {
			return s.enqueue(ctx, tx, notice.Resend(invite, uuid.New().String()))
		}))
		var second string
		check(t, s.admin.QueryRow(ctx, `SELECT delivery_id FROM app.mail_deliveries WHERE source_id=$1 AND delivery_id<>$2`, invite, first).Scan(&second))
		s.runUntil(t, s.client, `SELECT count(*)=2 FROM app.mail_deliveries WHERE source_id=$1 AND status='sent'`, invite)
		before := s.mailSrv.callsTotal()
		for _, id := range []string{first, second} {
			msg, ok := s.mailSrv.byKey(id)
			if !ok {
				t.Fatal("missing provider acceptance")
			}
			for i, tag := range []string{"", id} {
				n := signedDelivery(t, tracker, tag, msg.ID, trackedRecipient)
				if d := applyNotice(t, s, tracker, n, true, []delivery.Outcome{delivery.Applied, delivery.AlreadyApplied}[i]); d.DeliveryID != id {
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
		drift.mailWorker.PrepareTx = func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
			p, err := s.mailWorker.PrepareTx(ctx, tx, d)
			if _, accepted := s.mailSrv.byKey(d.ID); accepted {
				p = p.WithReplyTo("changed@example.test")
			}
			return p, err
		}
		drift.runUntil(t, s.client, `SELECT status='failed' AND provider_message_id IS NULL FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		m, ok := s.mailSrv.byKey(id)
		if !ok || s.mailSrv.callsFor(id) != 2 {
			t.Fatal("expected one technical retry with original key")
		}
		n := signedDelivery(t, tracker, id, m.ID, trackedRecipient)
		ctx := t.Context()
		o, err := tracker.Prepare(ctx, s.pool, n.SourceID, n.Delivery, true)
		check(t, err)
		rollback := errors.New("rollback")
		err = postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			d, err := o.Inspect(ctx, tx)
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
		applyNotice(t, s, tracker, n, true, delivery.Applied)
		check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			d, err := o.Inspect(ctx, tx)
			if err == nil && d.Outcome != delivery.AlreadyApplied {
				return errors.New("duplicate redrive allowed")
			}
			return err
		}))
		s.assertSQL(t, `SELECT status='failed' AND last_error_code='mail_permanent' AND provider_message_id=$2 AND attempt_count=2
			FROM app.mail_deliveries JOIN app.mail_delivered USING(delivery_id) WHERE delivery_id=$1`, id, m.ID)
	})
	t.Run("status only", func(t *testing.T) {
		ctx := t.Context()
		id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.runUntil(t, s.client, `SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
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
