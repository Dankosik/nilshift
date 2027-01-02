//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/integration/invitations/events/contract"
	mailsub "example.com/backend/tests/integration/invitations/events/mail/subscriber"
)

func (s *eventMailSuite) publishInvitation(t *testing.T, key, email string) (string, string, uint64) {
	t.Helper()
	id := s.postInvitation(t, key, email)
	eventID := s.eventIDFor(t, id)
	s.runRelayUntil(t, `SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID)
	var seq uint64
	check(t, s.invAdmin.QueryRow(t.Context(), `SELECT (metadata->'publication'->>'sequence')::bigint
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID).Scan(&seq))
	return id, eventID, seq
}

func (s *eventMailSuite) consumeThrough(t *testing.T, seq uint64) {
	t.Helper()
	ctx := t.Context()
	sub, err := connect(t, s.brokerSrv, broker.Provisioner).JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	done, result, stop := startBackground(t, ctx, func(run context.Context) error {
		return s.mailRunner.Run(run, s.mailRunnerConfig())
	})
	awaitCondOrDone(t, ctx, "durable Mail acknowledgement", done, result, func() bool {
		info, err := sub.Info(ctx)
		check(t, err)
		return info.AckFloor.Stream == seq && info.NumAckPending == 0 && info.NumPending == 0
	})
	check(t, stop())
}

func (s *eventMailSuite) fenceRuntime(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	s.stopProc(t, s.rpcServer)
	s.publisher.Conn.Close()
	_, err := s.invAdmin.Exec(ctx, `ALTER ROLE invitations_app NOLOGIN;
		ALTER ROLE invitations_worker NOLOGIN; ALTER ROLE mail_worker NOLOGIN`)
	check(t, err)
	_, err = s.invAdmin.Exec(ctx, `SELECT pg_terminate_backend(pid,2000) FROM pg_stat_activity
		WHERE usename IN ('invitations_app','invitations_worker','mail_worker')`)
	check(t, err)
	expect(t, s.invAdmin, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity
		WHERE usename IN ('invitations_app','invitations_worker','mail_worker'))`)
	for _, pool := range []*pgxpool.Pool{s.invAppPool, s.invWorkerPool, s.mailWorkerPool} {
		pool.Reset()
		requireLoginBlocked(t, pool)
	}
}

func requireLoginBlocked(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if e, ok := errors.AsType[*pgconn.PgError](pool.Ping(t.Context())); !ok || e.Code != "28000" {
		t.Fatal("expected operator NOLOGIN fence")
	}
}

func (s *eventMailSuite) reopenRuntime(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	_, err := s.invAdmin.Exec(ctx, `ALTER ROLE invitations_app LOGIN;
		ALTER ROLE invitations_worker LOGIN; ALTER ROLE mail_worker LOGIN`)
	check(t, err)
	check(t, s.invAppPool.Ping(ctx))
	check(t, s.invWorkerPool.Ping(ctx))
	check(t, s.mailWorkerPool.Ping(ctx))
	s.publisher = connect(t, s.brokerSrv, broker.Publisher)
	s.rpcServer = s.startMailRPC(t)
	awaitCondOrDone(t, ctx, "new mail source", s.rpcServer.Done(), s.rpcServer.Wait, func() bool {
		return rpcclient.Ready(ctx, s.workerConn)
	})
}

func retainedInvitation(t *testing.T, db *pgx.Conn, invitation, eventID string, original *js.RawStreamMsg) event.Message {
	t.Helper()
	var pub outbox.PublishEvent
	check(t, db.QueryRow(t.Context(), `SELECT args FROM app.river_job WHERE queue='publish'
		AND kind='publish_event' AND state='completed' AND args->>'event_id'=$1
		AND metadata->'publication'->>'stream'=$2 AND (metadata->'publication'->>'sequence')::bigint=$3`,
		eventID, contract.Stream, original.Sequence).Scan(&pub))
	msg, err := broker.Message(pub)
	check(t, err)
	id, created, err := contract.DecodeCreated(msg)
	check(t, err)
	if pub.Stream != contract.Stream || id.ID != eventID || created.InvitationID != invitation {
		t.Fatal("retained publication does not match the producer decision")
	}
	verifyInvitationCopy(t, msg, original)
	return msg
}

func verifyInvitationCopy(t *testing.T, msg event.Message, copyMsg *js.RawStreamMsg) {
	t.Helper()
	if copyMsg.Subject != msg.Subject || !bytes.Equal(copyMsg.Data, msg.Data) {
		t.Fatal("invitation subject or original bytes changed")
	}
	if copyMsg.Header.Get("Nats-Msg-Id") != broker.ID(t, msg) {
		t.Fatal("changed publication ID")
	}
}

func (s *eventMailSuite) resetRestoreState(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	_, err := s.invAdmin.Exec(ctx, `TRUNCATE app.invitations, app.request_receipt, app.river_job`)
	check(t, err)
	_, err = s.mailAdmin.Exec(ctx, `TRUNCATE app.inbox, app.mail_deliveries, app.river_job, app.inbox_quarantine`)
	check(t, err)
	admin := connect(t, s.brokerSrv, broker.Provisioner)
	stream, err := admin.JS.Stream(ctx, contract.Stream)
	check(t, err)
	check(t, stream.Purge(ctx))
	sub, err := admin.JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	cfg := sub.CachedInfo().Config
	check(t, admin.JS.DeleteConsumer(ctx, contract.Stream, mailsub.DefaultDurable))
	_, err = admin.JS.CreateConsumer(ctx, contract.Stream, cfg)
	check(t, err)
}

func (s *eventMailSuite) testEventMailIndependentRestore(t *testing.T) {
	reopen := func() { s.reopenRuntime(t) }
	t.Run("producerAfterMailApplied", func(sub *testing.T) {
		s.testInvitationsRestoreAfterMailApplied(sub, reopen)
	})
	t.Run("mailAfterProviderAcceptance", func(sub *testing.T) {
		s.resetRestoreState(sub)
		s.testMailRestoreAfterProviderAcceptance(sub, reopen)
	})
	t.Run("expiredPublication", func(sub *testing.T) {
		s.resetRestoreState(sub)
		s.testRestoreExpiredInvitationPublication(sub)
	})
}

func (s *eventMailSuite) testInvitationsRestoreAfterMailApplied(t *testing.T, reopen func()) {
	ctx := t.Context()
	key := uuid.New().String()
	id, eventID, seq := s.publishInvitation(t, key, email)
	s.consumeThrough(t, seq)
	delivery := s.deliveryIDFor(t, id)
	s.fenceRuntime(t)

	_, err := s.invAdmin.Exec(ctx, `CREATE TEMP TABLE saved_invitation AS TABLE app.invitations;
		CREATE TEMP TABLE saved_receipt AS TABLE app.request_receipt;
		CREATE TEMP TABLE saved_publication AS TABLE app.river_job;
		TRUNCATE app.invitations, app.request_receipt, app.river_job`)
	check(t, err)
	expect(t, s.invAdmin, `SELECT NOT EXISTS(TABLE app.request_receipt)
		AND NOT EXISTS(TABLE app.invitations) AND NOT EXISTS(TABLE app.river_job)`)
	expect(t, s.mailAdmin, `SELECT event_id=$1 AND stream_generation=$2 AND stream_sequence=$3
		AND entity_id=$4 FROM app.inbox`, eventID, s.generation, seq, id)
	blocked := post(t, s.apiServer, payload)
	blocked.Header.Set("Authorization", "Bearer "+s.adminToken)
	blocked.Header.Set("Idempotency-Key", `"`+key+`"`)
	send(t, s.apiServer, blocked, 503, "dependency_unavailable").hides(t, id)

	expect(t, s.invAdmin, `SELECT r.idempotency_key=$1 AND r.response->>'id'=i.id::text
		AND r.http_status=201 AND j.args->>'event_id'=$2 AND j.state='completed'
		AND (j.metadata->'publication'->>'sequence')::bigint=$3
		FROM saved_receipt r JOIN saved_invitation i ON i.id=$4 AND i.team_id=r.tenant_id AND i.created_by=r.principal_id
		JOIN saved_publication j ON j.args->>'event_id'=$2`, key, eventID, seq, id)
	_, err = s.invAdmin.Exec(ctx, `INSERT INTO app.invitations TABLE saved_invitation;
		INSERT INTO app.request_receipt TABLE saved_receipt;
		INSERT INTO app.river_job TABLE saved_publication;
		DROP TABLE saved_invitation, saved_receipt, saved_publication`)
	check(t, err)
	reopen()
	if s.postInvitation(t, key, email) != id {
		t.Fatal("old key returned a new decision")
	}
	expect(t, s.invAdmin, `SELECT (SELECT count(*)=1 FROM app.invitations)
		AND (SELECT count(*)=1 FROM app.request_receipt)
		AND (SELECT count(*)=1 AND bool_and(state='completed' AND args->>'event_id'=$1) FROM app.river_job)`, eventID)
	_, _, next := s.publishInvitation(t, uuid.New().String(), "new-command@example.test")
	s.consumeThrough(t, next)
	expect(t, s.mailAdmin, `SELECT (SELECT count(*)=2 FROM app.inbox)
		AND (SELECT count(*)=2 FROM app.river_job)
		AND count(*)=2 AND count(*) FILTER (WHERE source_id=$1 AND delivery_id=$2)=1
		FROM app.mail_deliveries`, id, delivery)
}

func (s *eventMailSuite) testMailRestoreAfterProviderAcceptance(t *testing.T, reopen func()) {
	ctx := t.Context()
	callsBefore := s.mailSrv.callsTotal()
	const recipient = "mail-restore@example.test"
	id, eventID, seq := s.publishInvitation(t, uuid.New().String(), recipient)
	s.consumeThrough(t, seq)
	delivery := s.deliveryIDFor(t, id)
	var deadline time.Time
	check(t, s.mailAdmin.QueryRow(ctx, "SELECT send_by FROM app.mail_deliveries WHERE delivery_id=$1", delivery).Scan(&deadline))
	_, err := s.mailAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE queue='mail'")
	check(t, err)
	s.mailSrv.queue(delivery, stubMailAction{dropAfterAccept: true})
	s.runMailWorkerUntil(t, 2, `SELECT d.status='pending' AND d.attempt_count=1 AND d.provider_message_id IS NULL
		AND j.state='discarded' FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, delivery)
	s.fenceRuntime(t)

	admin := connect(t, s.brokerSrv, broker.Provisioner)
	sub, err := admin.JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	advanced, err := sub.Info(ctx)
	check(t, err)
	_, err = s.mailAdmin.Exec(ctx, `CREATE TEMP TABLE saved_inbox AS TABLE app.inbox;
		CREATE TEMP TABLE saved_delivery AS TABLE app.mail_deliveries;
		CREATE TEMP TABLE saved_job AS TABLE app.river_job;
		TRUNCATE app.inbox, app.mail_deliveries, app.river_job`)
	check(t, err)
	expect(t, s.mailAdmin, `SELECT NOT EXISTS(TABLE app.inbox)
		AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.river_job)`)
	if advanced.AckFloor.Stream != seq || advanced.NumPending != 0 {
		t.Fatal("expected broker cursor ahead of restored Mail")
	}
	stream, err := s.recovery.JS.Stream(ctx, contract.Stream)
	check(t, err)
	raw, err := stream.GetMsg(ctx, seq)
	check(t, err)
	original := inbox.Delivery{
		LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: s.generation, Sequence: seq,
		Message: event.Message{Subject: raw.Subject, Data: raw.Data},
	}
	deliveries, err := mailsub.New()
	check(t, err)
	if err := inbox.Process(ctx, s.mailWorkerPool, original, deliveries.Handler()); err == nil {
		t.Fatal("operator fence admitted replay before provider reconciliation")
	}
	expect(t, s.mailAdmin, "SELECT NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.river_job)")
	expect(t, s.mailAdmin, `SELECT i.stream_generation=$1 AND i.stream_sequence=$2 AND i.event_id=$3
		AND i.logical_consumer=$4 AND d.delivery_id=$5 AND d.status='pending' AND d.provider_message_id IS NULL
		FROM saved_inbox i JOIN saved_delivery d ON d.source_id::text=i.entity_id
		JOIN saved_job j ON j.id=d.river_job_id AND j.args->>'delivery_id'=d.delivery_id::text`,
		s.generation, seq, eventID, mailsub.LogicalConsumer, delivery)
	accepted, ok := s.mailSrv.byKey(delivery)
	if !ok || accepted.ID == "" || len(accepted.To) != 1 || accepted.To[0] != recipient || s.mailSrv.callsTotal() != callsBefore+1 {
		t.Fatal("Mail owner cannot confirm the original delivery")
	}
	check(t, pgx.BeginFunc(ctx, s.mailAdmin, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.inbox TABLE saved_inbox;
			INSERT INTO app.mail_deliveries TABLE saved_delivery;
			INSERT INTO app.river_job TABLE saved_job;
			DROP TABLE saved_inbox, saved_delivery, saved_job`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries SET status='sent', provider_name='resend',
			provider_message_id=$2, finalized_at=now(), last_error_code=NULL WHERE delivery_id=$1`, delivery, accepted.ID)
		return err
	}))
	const reconciled = `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE delivery_id=$2
			AND status='sent' AND send_by=$3 AND provider_message_id=$4 AND attempt_count=1)
		AND NOT EXISTS(SELECT FROM app.river_job WHERE state NOT IN ('completed','discarded','cancelled'))
		AND NOT EXISTS(TABLE app.inbox_quarantine)`
	expect(t, s.mailAdmin, reconciled, eventID, delivery, deadline, accepted.ID)
	check(t, pgx.BeginFunc(ctx, s.mailAdmin, func(tx pgx.Tx) error {
		found, err := deliveries.Match(ctx, tx, original)
		if err == nil && !found {
			return errors.New("restored Mail evidence does not match the retained event")
		}
		return err
	}))

	check(t, admin.JS.DeleteConsumer(ctx, contract.Stream, mailsub.DefaultDurable))
	reset, err := admin.JS.CreateConsumer(ctx, contract.Stream, advanced.Config)
	check(t, err)
	behind, err := reset.Info(ctx)
	check(t, err)
	if behind.AckFloor.Stream >= seq || behind.NumPending != 1 {
		t.Fatalf("expected durable cursor behind reconciled Mail, got floor=%d pending=%d seq=%d", behind.AckFloor.Stream, behind.NumPending, seq)
	}
	reopen()
	s.consumeThrough(t, seq)
	expect(t, s.mailAdmin, reconciled, eventID, delivery, deadline, accepted.ID)
	nextID, _, nextSeq := s.publishInvitation(t, uuid.New().String(), "mail-canary@example.test")
	s.consumeThrough(t, nextSeq)
	s.runMailWorkerUntil(t, 2, "SELECT status='sent' FROM app.mail_deliveries WHERE source_id=$1", nextID)
	nextDelivery := s.deliveryIDFor(t, nextID)
	if _, ok := s.mailSrv.byKey(nextDelivery); !ok || nextDelivery == delivery ||
		s.mailSrv.callsTotal() != callsBefore+2 || s.mailSrv.callsFor(delivery) != 1 {
		t.Fatal("Mail recovery repeated the old send or lost the new one")
	}
	expect(t, s.mailAdmin, reconciled, eventID, delivery, deadline, accepted.ID)
	expect(t, s.mailAdmin, `SELECT count(*)=2 AND (SELECT count(*)=2 FROM app.inbox)
		AND (SELECT count(*)=2 FROM app.river_job) FROM app.mail_deliveries`)
}

func (s *eventMailSuite) testRestoreExpiredInvitationPublication(t *testing.T) {
	ctx := t.Context()
	callsBefore := s.mailSrv.callsTotal()
	id, eventID, seq := s.publishInvitation(t, uuid.New().String(), "expired-stream@example.test")
	originalGeneration := s.generation
	stream, err := s.recovery.JS.Stream(ctx, contract.Stream)
	check(t, err)
	original, err := stream.GetMsg(ctx, seq)
	check(t, err)
	provisioner := connect(t, s.brokerSrv, broker.Provisioner)
	sub, err := provisioner.JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	before, err := sub.Info(ctx)
	check(t, err)
	if before.AckFloor.Stream >= seq || before.NumPending != 1 {
		t.Fatalf("expected a single unconsumed publication, got floor=%d pending=%d seq=%d", before.AckFloor.Stream, before.NumPending, seq)
	}
	s.fenceRuntime(t)

	cfg := stream.CachedInfo().Config
	cfg.MaxAge, cfg.Duplicates = 300*time.Millisecond, 150*time.Millisecond
	_, err = provisioner.JS.UpdateStream(ctx, cfg)
	check(t, err)
	timeout, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err = backoff.Retry(timeout, func() (bool, error) {
		info, err := stream.Info(timeout)
		if err != nil {
			return false, backoff.Permanent(err)
		}
		if info.State.Msgs != 0 || info.State.FirstSeq != seq+1 {
			return false, errors.New("waiting for original range to expire")
		}
		return true, nil
	})
	check(t, err)
	if _, err := stream.GetMsg(ctx, seq); !errors.Is(err, js.ErrMsgNotFound) {
		t.Fatalf("expired sequence lookup = %v, want missing", err)
	}
	expect(t, s.mailAdmin, "SELECT NOT EXISTS(TABLE app.inbox) AND NOT EXISTS(TABLE app.mail_deliveries)")
	requireLoginBlocked(t, s.mailWorkerPool)

	msg := retainedInvitation(t, s.invAdmin, id, eventID, original)
	s.brokerSrv = broker.StartInvitations(t)
	s.generation = uuid.New().String()
	replacement, err := connect(t, s.brokerSrv, broker.Recovery).JS.Stream(ctx, contract.Stream)
	check(t, err)
	if replacement.CachedInfo().State.Msgs != 0 || s.generation == originalGeneration {
		t.Fatal("expected an empty replacement stream in a new generation")
	}
	operator := connect(t, s.brokerSrv, broker.Publisher)
	ack, err := broker.Send(ctx, operator, contract.Stream, msg)
	check(t, err)
	if ack.Duplicate || ack.Stream != contract.Stream {
		t.Fatal("replacement stream did not accept the original")
	}
	recovered, err := replacement.GetMsg(ctx, ack.Sequence)
	check(t, err)
	verifyInvitationCopy(t, msg, recovered)
	operator.Conn.Close()
	s.reopenRuntime(t)
	s.consumeThrough(t, ack.Sequence)
	expect(t, s.mailAdmin, `SELECT count(*)=1 AND bool_and(event_id=$1 AND stream_generation=$2 AND stream_sequence=$3
		AND logical_consumer=$4) AND NOT EXISTS(TABLE app.inbox_quarantine) FROM app.inbox`,
		eventID, s.generation, ack.Sequence, mailsub.LogicalConsumer)
	s.runMailWorkerUntil(t, 2, "SELECT status='sent' FROM app.mail_deliveries WHERE source_id=$1", id)
	if _, ok := s.mailSrv.byKey(s.deliveryIDFor(t, id)); !ok || s.mailSrv.callsTotal() != callsBefore+1 {
		t.Fatal("restored publication did not produce one accepted delivery")
	}
}
