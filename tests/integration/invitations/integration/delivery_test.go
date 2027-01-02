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

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailworker"
	delivery "example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/invitations/jobs/webhooks"
	"example.com/backend/tests/integration/invitations/notice"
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

func testResendDeliveryAccess(t *testing.T, s *trackedDispatch) {
	opts := s.opts
	assertWorkerDenied := func(label string) {
		t.Helper()
		runCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if err := s.local.Run(runCtx, s.pool, s.cfg); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("%s: worker Run = %v, want jobs.ErrAccess", label, err)
		}
	}
	s.exec(t, "ALTER TABLE app.mail_delivered SET UNLOGGED")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("unlogged delivery evidence accepted: %v", err)
	}
	s.exec(t, "ALTER TABLE app.mail_delivered SET LOGGED")
	s.exec(t, "CREATE ROLE invitations_operator; GRANT SELECT ON app.resend_attempts TO invitations_operator")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("operator read of delivery attempts accepted: %v", err)
	}
	s.exec(t, "REVOKE SELECT ON app.resend_attempts FROM invitations_operator")
	s.exec(t, "GRANT SELECT(request_witness) ON app.resend_attempts TO invitations_operator")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("operator read of request evidence accepted: %v", err)
	}
	s.exec(t, "REVOKE SELECT(request_witness) ON app.resend_attempts FROM invitations_operator")
	s.exec(t, "DROP ROLE invitations_operator")
	s.exec(t, "ALTER TABLE app.resend_attempts ALTER COLUMN authorized_at DROP NOT NULL, ADD CONSTRAINT required_authorized NOT NULL authorized_at NOT VALID")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("unvalidated authorization timestamp accepted: %v", err)
	}
	s.exec(t, "ALTER TABLE app.resend_attempts VALIDATE CONSTRAINT required_authorized")
	s.exec(t, "ALTER TABLE app.resend_attempts ALTER COLUMN authorized_at DROP DEFAULT")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("missing authorization timestamp default accepted: %v", err)
	}
	s.exec(t, "ALTER TABLE app.resend_attempts ALTER COLUMN authorized_at SET DEFAULT clock_timestamp() + interval '1 day'")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("extended authorization window accepted: %v", err)
	}
	s.exec(t, "ALTER TABLE app.resend_attempts ALTER COLUMN authorized_at SET DEFAULT clock_timestamp()")
	s.exec(t, "REVOKE INSERT ON app.mail_delivered FROM invitations_worker")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("missing delivery grant accepted: %v", err)
	}
	assertWorkerDenied("missing mail_delivered insert")
	s.exec(t, "GRANT INSERT(delivery_id, delivered_at) ON app.mail_delivered TO invitations_worker")
	if _, err := migrate.Run(t.Context(), opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("worker requires table insert access: %v", err)
	}
	assertWorkerDenied("column-only mail_delivered insert")
	s.exec(t, "REVOKE INSERT(delivery_id, delivered_at) ON app.mail_delivered FROM invitations_worker")
	s.exec(t, "GRANT INSERT ON app.mail_delivered TO invitations_worker")
	s.exec(t, "REVOKE UPDATE (hold_reason) ON app.resend_attempts FROM invitations_worker")
	assertWorkerDenied("missing resend_attempts.hold_reason update")
	s.exec(t, "GRANT UPDATE (hold_reason) ON app.resend_attempts TO invitations_worker")
	s.exec(t, "REVOKE INSERT (request_witness) ON app.resend_attempts FROM invitations_worker")
	assertWorkerDenied("missing resend_attempts.request_witness insert")
	s.exec(t, "GRANT INSERT (request_witness) ON app.resend_attempts TO invitations_worker")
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
	opts  migrate.Options
}

func newTrackedDispatchOn(t *testing.T, cluster *pgtest.Cluster) (*trackedDispatch, delivery.Tracker) {
	t.Helper()
	s := newDispatchSuiteOn(t, cluster)
	s.assertSQL(t, "SELECT to_regclass('app.resend_attempts') IS NULL")
	opts := trackDeliveries(t, s)
	keyFile := t.TempDir() + "/recipient"
	check(t, os.WriteFile(keyFile, bytes.Repeat([]byte{1}, 32), 0o600))
	source := resendhook.Source{SourceID: "resend:test:invitations", RecipientKeyFiles: map[string]string{"v1": keyFile}}
	r, err := source.Open()
	check(t, err)
	tracker := delivery.Tracker{Recipients: r}
	return &trackedDispatch{dispatchSuite: s, local: trackedMail, cfg: trackedWorkerConfig(t, s, source), opts: opts}, tracker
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

func applyNotice(t *testing.T, s *dispatchSuite, tracker delivery.Tracker, n resendhook.Notice, want delivery.Outcome) delivery.Decision {
	t.Helper()
	ctx := t.Context()
	var err error
	var d delivery.Decision
	check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		d, err = tracker.ApplyTx(ctx, tx, n)
		return err
	}))
	if d.Outcome != want || (want == delivery.Blocked && d.Reason == "") {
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

func testResendDeliveryFacts(t *testing.T, cluster *pgtest.Cluster) {
	s, tracker := newTrackedDispatchOn(t, cluster)
	t.Run("access", func(t *testing.T) { testResendDeliveryAccess(t, s) })
	reader := pgtest.DiagnosticReader(t, s.admin, "tests/diagnostics/sql/resend_gaps.sql")
	t.Run("business effect rolls back with late delivery", func(t *testing.T) {
		invite := uuid.New().String()
		id, emailID := lostReply(t, s, invite)
		n := signedDelivery(t, tracker, id, emailID, trackedRecipient)
		withEffect := tracker
		unavailable := errors.New("pickup unavailable")
		withEffect.OnDeliveredTx = func(ctx context.Context, tx pgx.Tx, fact delivery.Delivered) error {
			if fact.DeliveryID != id || fact.SourceKind != "invitation" || fact.SourceID != invite ||
				fact.DeliveryKey != notice.Initial(invite).DeliveryKey || !fact.DeliveredAt.Equal(n.Delivery.OccurredAt) {
				t.Fatal("wrong delivery identity or time")
			}
			var visible bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1)", id).Scan(&visible); err != nil {
				return err
			}
			if !visible {
				t.Fatal("delivery missing from effect transaction")
			}
			return unavailable
		}
		err := postgres.Transact(t.Context(), s.pool, func(tx pgx.Tx) error {
			_, err := withEffect.ApplyTx(t.Context(), tx, n)
			return err
		})
		if !errors.Is(err, unavailable) {
			t.Fatalf("effect failure: %v", err)
		}
		s.assertSQL(t, `SELECT provider_message_id IS NULL AND NOT EXISTS(SELECT FROM app.resend_bindings WHERE delivery_id=$1)
			AND NOT EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1) FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		applyNotice(t, s.dispatchSuite, tracker, n, delivery.Applied)
		applyNotice(t, s.dispatchSuite, withEffect, n, delivery.AlreadyApplied)
	})
	for _, response := range []string{"matching", "conflicting", "lost"} {
		t.Run("early evidence with "+response+" reply", func(t *testing.T) {
			conflict := response == "conflicting"
			var other, otherEmail string
			if conflict {
				other, otherEmail = lostReply(t, s, uuid.New().String())
				applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, other, otherEmail, trackedRecipient), delivery.Applied)
			}
			id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
			accepted, release := make(chan string, 1), make(chan string, 1)
			s.exec(t, `UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1`, id)
			s.mailSrv.queue(id, stubMailAction{accepted: accepted, release: release, dropAfterAccept: response == "lost"})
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
			applyNotice(t, s.dispatchSuite, tracker, n, delivery.Applied)
			s.assertSQL(t, `SELECT d.status='sent' AND d.provider_message_id=$2 AND j.state='running'
				FROM app.mail_deliveries d JOIN app.mail_delivered USING(delivery_id)
				JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text WHERE d.delivery_id=$1`, id, emailID)
			reply := emailID
			if conflict {
				reply = otherEmail
			}
			release <- reply
			awaitSQLOrDone(t, t.Context(), s.admin, done, runErr, 15*time.Second, 15*time.Millisecond,
				`SELECT finalized_at IS NOT NULL FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
			check(t, stop())
			s.assertSQL(t, `SELECT j.state='completed' AND d.attempt_count=1 AND d.river_job_id IS NOT DISTINCT FROM j.id
				AND d.status='sent' AND d.last_error_code IS NULL FROM app.mail_deliveries d
				JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text WHERE d.delivery_id=$1`, id)
			if conflict {
				s.assertSQL(t, `SELECT hold_reason IS NOT DISTINCT FROM 'tag_conflict' AND email_id=$2
					FROM app.resend_attempts JOIN app.resend_bindings USING(delivery_id)
					JOIN app.mail_delivered USING(delivery_id) WHERE delivery_id=$1`, other, otherEmail)
			}
			s.assertSQL(t, `SELECT d.provider_message_id=$2 AND coalesce(a.hold_reason,'')=$3
				FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
				JOIN app.mail_delivered USING(delivery_id) WHERE d.delivery_id=$1`, id, emailID, map[bool]string{true: "send_conflict"}[conflict])
			expect(t, reader, `SELECT count(*)=$2 AND count(*) FILTER(WHERE held AND delivered AND NOT needs_binding)=$2
				FROM diagnostics.resend_gaps WHERE delivery_id=$1`, id, map[bool]int{true: 1}[conflict])
			expect(t, reader, `SELECT held=$2 AND delivered AND delivered_at IS NOT NULL AND NOT needs_binding
				FROM diagnostics.resend_delivery WHERE delivery_id=$1`, id, conflict)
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
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, b, msg.ID, trackedRecipient), delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, a, msg.ID, trackedRecipient), delivery.Blocked)
		resumeDispatch(t, s, b)
		assertBothHeld(t, a, b)
	})
	t.Run("concurrent first bindings hold both deliveries", func(t *testing.T) {
		a, emailID := lostReply(t, s, uuid.New().String())
		b, _ := lostReply(t, s, uuid.New().String())
		n := signedDelivery(t, tracker, b, emailID, trackedRecipient)
		ctx := t.Context()
		var wait func() error
		check(t, postgres.Transact(ctx, s.pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO app.resend_bindings(delivery_id,source_id,email_id)
				VALUES($1,$2,$3)`, a, tracker.Recipients.SourceID(), emailID)
			if err != nil {
				return err
			}
			done, result, _ := startBackground(t, ctx, func(ctx context.Context) error {
				return postgres.TransactWithWriteTimeouts(ctx, s.pool, func(tx pgx.Tx) error {
					d, err := tracker.ApplyTx(ctx, tx, n)
					if err == nil && d.Outcome != delivery.Blocked {
						return errors.New("competing binding succeeded")
					}
					return err
				})
			})
			wait = result
			awaitSQLOrDone(t, ctx, s.admin, done, result, 5*time.Second, 10*time.Millisecond,
				`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1::integer=ANY(pg_blocking_pids(pid)))`, tx.Conn().PgConn().PID())
			return nil
		}))
		check(t, wait())
		assertBothHeld(t, a, b)
	})
	t.Run("response claims another delivery", func(t *testing.T) {
		b, emailID := lostReply(t, s, uuid.New().String())
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, b, emailID, trackedRecipient), delivery.Applied)
		a := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		release := make(chan string, 1)
		release <- emailID
		s.mailSrv.queue(a, stubMailAction{accepted: make(chan string, 1), release: release})
		s.runUntil(t, `SELECT status='cancelled' FROM app.mail_deliveries WHERE delivery_id=$1`, a)
		s.assertSQL(t, `SELECT hold_reason='send_conflict' AND provider_message_id IS NULL
			AND d.attempt_count=1 AND d.river_job_id IS NOT DISTINCT FROM j.id
			FROM app.resend_attempts JOIN app.mail_deliveries d USING(delivery_id)
			JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text WHERE d.delivery_id=$1`, a)
		s.assertSQL(t, `SELECT hold_reason IS NOT DISTINCT FROM 'tag_conflict' AND email_id=$2
			FROM app.resend_attempts JOIN app.resend_bindings USING(delivery_id)
			JOIN app.mail_delivered USING(delivery_id) WHERE delivery_id=$1`, b, emailID)

		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, a, emailID, trackedRecipient), delivery.Blocked)
		s.assertSQL(t, `SELECT hold_reason='send_conflict' FROM app.resend_attempts WHERE delivery_id=$1`, a)
	})
	t.Run("proof requires source tag and recipient", func(t *testing.T) {
		id, emailID := lostReply(t, s, uuid.New().String())
		n := signedDelivery(t, tracker, id, emailID, trackedRecipient)
		foreign := n
		foreign.SourceID = "resend:other"
		applyNotice(t, s.dispatchSuite, tracker, foreign, delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, "", emailID, trackedRecipient), delivery.Blocked)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, id, emailID, "other@example.test"), delivery.Blocked)
		s.assertSQL(t, `SELECT provider_message_id IS NULL AND NOT EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1)
			FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		resumeDispatch(t, s, id)
	})
	t.Run("a second provider ID cannot replace acceptance", func(t *testing.T) {
		id, emailID := lostReply(t, s, uuid.New().String())
		n := signedDelivery(t, tracker, id, emailID, trackedRecipient)
		applyNotice(t, s.dispatchSuite, tracker, n, delivery.Applied)
		other := signedDelivery(t, tracker, id, uuid.New().String(), trackedRecipient)
		applyNotice(t, s.dispatchSuite, tracker, other, delivery.Blocked)
		s.assertSQL(t, `SELECT hold_reason='email_conflict' AND provider_message_id=$2 AND b.email_id=$2
			FROM app.mail_deliveries JOIN app.resend_attempts USING(delivery_id)
			JOIN app.resend_bindings b USING(delivery_id) JOIN app.mail_delivered USING(delivery_id)
			WHERE delivery_id=$1`, id, emailID)
		resumeDispatch(t, s, id)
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
		applyNotice(t, s.dispatchSuite, rotated, signedDelivery(t, tracker, id, emailID, trackedRecipient), delivery.Applied)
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
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, id, emailID, trackedRecipient), delivery.Applied)
		s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='revoked' AND provider_message_id=$2
			FROM app.mail_deliveries JOIN app.mail_delivered USING(delivery_id) WHERE delivery_id=$1`, id, emailID)
	})
	t.Run("quota wake respects first authorization", func(t *testing.T) {
		id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.exec(t, `UPDATE app.mail_deliveries SET send_by=now()+interval '48 hours' WHERE delivery_id=$1`, id)
		s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "monthly_quota_exceeded", retryAfter: "259200"})
		s.runUntil(t, `SELECT state='scheduled' FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
		s.assertSQL(t, `SELECT d.status='pending' AND j.attempt=0 AND
			j.scheduled_at BETWEEN a.authorized_at+interval '24 hours'-interval '2 seconds'
			AND a.authorized_at+interval '24 hours'+interval '2 seconds'
			FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
			JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
	})
	t.Run("deadline and idempotency window", func(t *testing.T) {
		id := s.createInvitation(t, uuid.New().String(), trackedRecipient)
		s.exec(t, `UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1`, id)
		s.runUntil(t, `SELECT status='cancelled' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		s.assertSQL(t, `SELECT NOT EXISTS(SELECT FROM app.resend_attempts WHERE delivery_id=$1)`, id)
		applyNotice(t, s.dispatchSuite, tracker, signedDelivery(t, tracker, id, uuid.New().String(), trackedRecipient), delivery.Blocked)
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
				if d := applyNotice(t, s.dispatchSuite, tracker, n, []delivery.Outcome{delivery.Applied, delivery.AlreadyApplied}[i]); d.DeliveryID != id {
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
		applyNotice(t, s.dispatchSuite, tracker, n, delivery.Applied)
		applyNotice(t, s.dispatchSuite, tracker, n, delivery.AlreadyApplied)
		s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='request_changed' AND provider_message_id=$2 AND attempt_count=1
			FROM app.mail_deliveries JOIN app.mail_delivered USING(delivery_id) WHERE delivery_id=$1`, id, m.ID)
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
