//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/examples/invitations/events/producer"
	relayworker "example.com/backend/examples/invitations/events/worker"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inboxmail"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type queryRowHookTx struct {
	pgx.Tx
	onQuery func(sql string, args []any)
}

func TestMailRestoreAfterProviderAcceptance(t *testing.T) {
	s := newEventMailSuite(t)
	ctx := t.Context()
	const recipient = "mail-restore@example.test"
	id, eventID, seq := s.publishInvitation(t, uuid.New().String(), recipient)
	s.consumeThrough(t, seq)
	delivery := s.deliveryIDFor(t, id)
	var deadline time.Time
	check(t, s.mailAdmin.QueryRow(ctx, "SELECT send_by FROM app.mail_deliveries WHERE delivery_id=$1", delivery).Scan(&deadline))
	_, err := s.mailAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE queue='mail'")
	check(t, err)
	s.mailSrv.queue(delivery, stubMailAction{dropAfterAccept: true})
	s.runMailWorkerUntil(t, `SELECT d.status='pending' AND d.attempt_count=1 AND d.provider_message_id IS NULL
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
	if !ok || accepted.ID == "" || len(accepted.To) != 1 || accepted.To[0] != recipient || s.mailSrv.callsTotal() != 1 {
		t.Fatal("Mail owner cannot confirm the original delivery")
	}
	check(t, pgx.BeginFunc(ctx, s.mailAdmin, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.inbox TABLE saved_inbox;
			INSERT INTO app.mail_deliveries TABLE saved_delivery;
			INSERT INTO app.river_job TABLE saved_job`); err != nil {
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
	if behind.AckFloor.Stream != 0 || behind.NumPending != 1 {
		t.Fatal("expected durable cursor behind reconciled Mail")
	}
	s.reopenRuntime(t)
	s.consumeThrough(t, seq)
	expect(t, s.mailAdmin, reconciled, eventID, delivery, deadline, accepted.ID)
	nextID, _, nextSeq := s.publishInvitation(t, uuid.New().String(), "mail-canary@example.test")
	s.consumeThrough(t, nextSeq)
	s.runMailWorkerUntil(t, "SELECT status='sent' FROM app.mail_deliveries WHERE source_id=$1", nextID)
	nextDelivery := s.deliveryIDFor(t, nextID)
	if _, ok := s.mailSrv.byKey(nextDelivery); !ok || nextDelivery == delivery ||
		s.mailSrv.callsTotal() != 2 || s.mailSrv.callsFor(delivery) != 1 {
		t.Fatal("Mail recovery repeated the old send or lost the new one")
	}
	expect(t, s.mailAdmin, reconciled, eventID, delivery, deadline, accepted.ID)
	expect(t, s.mailAdmin, `SELECT count(*)=2 AND (SELECT count(*)=2 FROM app.inbox)
		AND (SELECT count(*)=2 FROM app.river_job) FROM app.mail_deliveries`)
}

func (tx *queryRowHookTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if tx.onQuery != nil {
		tx.onQuery(sql, args)
	}
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func TestMailMatchReadCommittedAndConflictAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	provisionMailDB(t, cluster)

	admin := connectConn(t, cluster.AdminDSN("mail"))
	pool := openWorkerPool(t, "mail", cluster.Config("mail_worker"))

	deliveries, err := mailsub.New()
	check(t, err)

	t.Run("unfinished_delivery_with_terminal_job", func(t *testing.T) {
		id := uuid.NewV7().String()
		msg, err := contract.EncodeCreated(uuid.NewV7().String(), id, time.Now())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 4, Message: msg,
		}
		check(t, inbox.Process(ctx, pool, d, deliveries.Handler()))
		_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='discarded', finalized_at=now()
			WHERE args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)`, id)
		check(t, err)
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			matched, err := deliveries.Match(ctx, tx, d)
			if matched || !errors.Is(err, inbox.ErrUncertain) || !errors.Is(err, inboxmail.ErrTerminalJob) {
				t.Fatalf("discarded job for pending delivery matched %t, %v", matched, err)
			}
			return nil
		}))
		check(t, inbox.Process(ctx, pool, d, deliveries.Handler()))
		for i, state := range []string{"discarded", "pending", "missing"} {
			switch state {
			case "pending":
				_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='pending', finalized_at=NULL
					WHERE args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)`, id)
			case "missing":
				_, err = admin.Exec(ctx, `DELETE FROM app.river_job
					WHERE args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)`, id)
			}
			check(t, err)
			eventID := uuid.NewV7().String()
			d.Message, err = contract.EncodeCreated(eventID, id, time.Now())
			check(t, err)
			d.Sequence = 100 + uint64(i)
			d.Final = false
			if err := inbox.Process(ctx, pool, d, deliveries.Handler()); err == nil || errors.Is(err, inbox.ErrQuarantined) || errors.Is(err, inbox.ErrUncertain) {
				t.Fatalf("new event with %s job should retry: %v", state, err)
			}
			d.Final = true
			if err := inbox.Process(ctx, pool, d, deliveries.Handler()); !errors.Is(err, inbox.ErrQuarantined) {
				t.Fatalf("new event reused %s job: %v", state, err)
			}
			expect(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)
				AND EXISTS(SELECT FROM app.inbox_quarantine WHERE event_id=$1 AND resolution_state='investigating')
				AND NOT EXISTS(SELECT FROM app.river_job j JOIN app.mail_deliveries d ON j.args->>'delivery_id'=d.delivery_id::text
					WHERE d.source_id=$2 AND j.state NOT IN ('discarded','pending'))`, eventID, id)
		}
	})

	t.Run("pending_to_accepted_and_job_cleanup_race", func(t *testing.T) {
		eventID := uuid.NewV7()
		invID := uuid.NewV7().String()
		msg, err := contract.EncodeCreated(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 1, Message: msg,
		}
		check(t, inbox.Process(ctx, pool, d, deliveries.Handler()))

		mailSrv := startResendStub(t)
		resendClient := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))

		completeAndClean := func() {
			reg := jobs.NewRegistry()
			reg.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
			jobs.Register(reg, mailenqueue.Queue, 1, &mailworker.Worker{
				Pool: pool, Sender: resendClient, SendTimeout: 2 * time.Second,
				Source: mailworker.TxSource(func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
					return mailworker.Ready("race@example.test", mailtemplate.Rendered{
						Subject: "Invitation", Text: "Hello", HTML: "<p>Hello</p>",
					}), nil
				}),
			})
			done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
				return jobs.Run(runCtx, pool, reg)
			})
			awaitSQLOrDone(t, ctx, admin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT d.status='sent' AND j.state='completed'
				FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
				WHERE d.source_id=$1`, invID)
			check(t, stopRun())
			_, err := admin.Exec(ctx, `DELETE FROM app.river_job
				WHERE queue=$1 AND state='completed'
				  AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$2))`,
				mailenqueue.Queue, invID)
			check(t, err)
		}

		deliveryQueries := 0
		triggered := false
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = '30s'"); err != nil {
				return err
			}
			hooked := &queryRowHookTx{
				Tx: tx,
				onQuery: func(sql string, _ []any) {
					if strings.Contains(sql, "FROM app.mail_deliveries") || strings.Contains(sql, "FROM app.river_job") {
						deliveryQueries++
					}
					if !triggered && strings.Contains(sql, "FROM app.river_job") {
						triggered = true
						completeAndClean()
					}
				},
			}
			matched, matchErr := deliveries.Match(ctx, hooked, d)
			if matchErr != nil || !matched {
				t.Fatalf("Match during pending->accepted+cleanup race = (%v, %v), want (true, nil)", matched, matchErr)
			}
			return nil
		}))
		if !triggered || deliveryQueries != 1 {
			t.Fatalf("expected single combined delivery+job query after trigger: triggered=%v queries=%d", triggered, deliveryQueries)
		}
		if mailSrv.callsTotal() != 1 {
			t.Fatalf("expected 1 provider call, got %d", mailSrv.callsTotal())
		}
	})

	t.Run("concurrent_delivery_between_inbox_and_mail_read", func(t *testing.T) {
		eventID := uuid.NewV7()
		invID := uuid.NewV7().String()
		msg, err := contract.EncodeCreated(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 2, Message: msg,
		}
		delivered := false
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = '30s'"); err != nil {
				return err
			}
			hooked := &queryRowHookTx{
				Tx: tx,
				onQuery: func(sql string, _ []any) {
					if !delivered && strings.Contains(sql, "FROM app.mail_deliveries") {
						delivered = true
						check(t, inbox.Process(ctx, pool, d, deliveries.Handler()))
					}
				},
			}
			matched, matchErr := deliveries.Match(ctx, hooked, d)
			if matchErr != nil || !matched {
				t.Fatalf("Match during concurrent ordinary delivery = (%v, %v), want (true, nil)", matched, matchErr)
			}
			return nil
		}))
		if !delivered {
			t.Fatal("concurrent delivery hook did not run")
		}
	})

	t.Run("conflicting_delivery_rolls_back_redrive", func(t *testing.T) {
		invID := uuid.NewV7().String()
		_, err := admin.Exec(ctx, `INSERT INTO app.mail_deliveries
			(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
			VALUES ($1, $2, 'other_kind', $3, 'invitation', 1, now() + interval '1 hour')`,
			uuid.NewV7(), "invitation:"+invID, invID)
		check(t, err)

		eventID := uuid.NewV7()
		msg, err := contract.EncodeCreated(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 3, Message: msg, Final: true,
		}
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			if matched, err := deliveries.Match(ctx, tx, d); matched || !errors.Is(err, inbox.ErrConflict) {
				t.Fatalf("mail match = %t, %v, want conflict", matched, err)
			}
			return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
		}))
		var caseID uuid.UUID
		check(t, admin.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine WHERE stream_sequence=3").Scan(&caseID))

		err = inbox.Redrive(ctx, pool, caseID, deliveries.Handler())
		if !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("Redrive with conflicting delivery = %v, want inbox.ErrConflict", err)
		}
		expect(t, admin, `SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1`, caseID)
	})

	t.Run("parked_mail_cannot_resolve_quarantine", func(t *testing.T) {
		id := uuid.NewV7().String()
		msg, err := contract.EncodeCreated(uuid.NewV7().String(), id, time.Now())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 5, Message: msg,
		}
		check(t, inbox.Process(ctx, pool, d, deliveries.Handler()))
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
		}))
		var caseID uuid.UUID
		check(t, admin.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine WHERE stream_sequence=5").Scan(&caseID))
		var jobID int64
		check(t, admin.QueryRow(ctx, `UPDATE app.river_job SET state='pending'
			WHERE args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)
			RETURNING id`, id).Scan(&jobID))
		assertHeld := func() {
			t.Helper()
			check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
				matched, err := deliveries.Match(ctx, tx, d)
				if matched || !errors.Is(err, inbox.ErrUncertain) || errors.Is(err, inboxmail.ErrTerminalJob) {
					t.Errorf("parked job matched %t, %v", matched, err)
				}
				return nil
			}))
			if err := inbox.Redrive(ctx, pool, caseID, deliveries.Handler()); !errors.Is(err, inbox.ErrUncertain) || errors.Is(err, inboxmail.ErrTerminalJob) {
				t.Errorf("redrive with parked job returned %v", err)
			}
			expect(t, admin, "SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1", caseID)
		}
		assertHeld()
		_, err = admin.Exec(ctx, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, finalized_at)
			SELECT kind, queue, args, max_attempts, 'discarded', now() FROM app.river_job WHERE id=$1`, jobID)
		check(t, err)
		assertHeld()
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='scheduled' WHERE id=$1", jobID)
		check(t, err)
		check(t, inbox.Redrive(ctx, pool, caseID, deliveries.Handler()))
		expect(t, admin, "SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1", caseID)
	})
}

type eventMailRecoverySuite struct {
	cluster        *pgtest.Cluster
	brokerSrv      *broker.Server
	mailSrv        *resendStub
	invAdmin       *pgx.Conn
	mailAdmin      *pgx.Conn
	invAppPool     *pgxpool.Pool
	invWorkerPool  *pgxpool.Pool
	mailWorkerPool *pgxpool.Pool
	publisher      *jetstream.Client
	certDir        string
	sourceClient   invmailv1.InvitationsMailServiceClient
	resendClient   *resend.Client
	enqueueEvent   func(context.Context, pgx.Tx, string) error
	teamID         string
	creatorID      string
}

func newEventMailRecoverySuite(t *testing.T) *eventMailRecoverySuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")
	cluster.ProvisionReader(t, "invitations", "invitation_mail_source")
	provisionMailDB(t, cluster)

	invAdmin := connectConn(t, cluster.AdminDSN("invitations"))
	mailAdmin := connectConn(t, cluster.AdminDSN("mail"))
	invAppPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	invWorkerPool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))
	mailWorkerPool := openWorkerPool(t, "mail", cluster.Config("mail_worker"))

	brokerSrv := broker.StartInvitations(t)
	certDir := t.TempDir()
	check(t, mtls.WriteServer(certDir, "invitations-mail.test", time.Now(), "mail-worker.test"))
	rpcAddr := freeAddress(t)
	sourceBin := buildBinary(t, certDir, "mail-source", "../events/cmd/mail-source")

	sourceCfgPath := writeJSONFile(t, certDir, "mail-source.yaml", pgpeer.Config{
		Postgres: cluster.Config("invitations_reader"),
		RPC: peerapi.Config{
			Server: service.Server{ListenOn: rpcAddr, TimeoutMillis: 2000, MaxBytes: 64 << 10, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
			TLS: peer.TLS{
				CAFile:   filepath.Join(certDir, "ca.pem"),
				CertFile: filepath.Join(certDir, "server.pem"),
				KeyFile:  filepath.Join(certDir, "server.key"),
			},
			AllowedPeers: []string{"mail-worker.test"},
		},
	})
	sourceProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, sourceBin, "-f", sourceCfgPath)

	workerConn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10,
		rpcclient.Target{Target: rpcAddr, TimeoutMillis: 1500},
		peer.TLS{
			CAFile:   filepath.Join(certDir, "ca.pem"),
			CertFile: filepath.Join(certDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(certDir, "mail-worker.test.key"),
		},
		"invitations-mail.test",
	)
	check(t, err)
	t.Cleanup(func() { _ = workerConn.Close() })
	readyCtx, readyCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer readyCancel()
	awaitCondOrDone(t, readyCtx, "mail RPC ready", sourceProc.Done(), sourceProc.Wait, func() bool {
		return rpcclient.Ready(readyCtx, workerConn)
	})

	mailSrv := startResendStub(t)
	resendClient := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))
	enqueueEvent := openProducer(t, invAppPool, producer.Attach)

	return &eventMailRecoverySuite{
		cluster:        cluster,
		brokerSrv:      brokerSrv,
		mailSrv:        mailSrv,
		invAdmin:       invAdmin,
		mailAdmin:      mailAdmin,
		invAppPool:     invAppPool,
		invWorkerPool:  invWorkerPool,
		mailWorkerPool: mailWorkerPool,
		publisher:      connect(t, brokerSrv, broker.Publisher),
		certDir:        certDir,
		sourceClient:   invmailv1.NewInvitationsMailServiceClient(workerConn),
		resendClient:   resendClient,
		enqueueEvent:   enqueueEvent,
		teamID:         uuid.NewV7().String(),
		creatorID:      uuid.NewV7().String(),
	}
}

func (s *eventMailRecoverySuite) createAndPublish(t *testing.T, recipient string) (string, string, uint64) {
	t.Helper()
	ctx := t.Context()
	invID := uuid.NewV7().String()
	check(t, pgx.BeginFunc(ctx, s.invAppPool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.invitations (team_id, id, created_by, email) VALUES ($1,$2,$3,$4)`,
			s.teamID, invID, s.creatorID, recipient); err != nil {
			return err
		}
		return s.enqueueEvent(ctx, tx, invID)
	}))
	_, eventID := invitationJob(t, s.invAdmin, invID)
	done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
		return broker.RunRelay(runCtx, s.invWorkerPool, relayworker.Relay(), nil, broker.Publish(s.publisher))
	})
	awaitSQLOrDone(t, ctx, s.invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT state='completed'
		AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE args->>'event_id'=$1`, eventID)
	check(t, stopRun())
	var seq uint64
	check(t, s.invAdmin.QueryRow(ctx, `SELECT (metadata->'publication'->>'sequence')::bigint
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID).Scan(&seq))
	return invID, eventID, seq
}

func (s *eventMailRecoverySuite) runMailWorkerUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return runRemoteMail(runCtx, s.mailWorkerPool, s.resendClient, s.sourceClient, 1)
	})
	awaitSQLOrDone(t, t.Context(), s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func TestEventMailQuarantineRedrive(t *testing.T) {
	s := newEventMailRecoverySuite(t)
	ctx := t.Context()
	deliveries, err := mailsub.New()
	check(t, err)

	recClient := connect(t, s.brokerSrv, broker.Recovery)
	invStream, err := recClient.JS.Stream(ctx, contract.Stream)
	check(t, err)

	t.Run("quarantine_redrive_delivers_once_and_refuses_repeat", func(t *testing.T) {
		const firstEmail = "lost-final@example.test"
		inv1, evt1, seq1 := s.createAndPublish(t, firstEmail)
		raw1, err := invStream.GetMsg(ctx, seq1)
		check(t, err)
		d1 := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: seq1,
			Message: retainedInvitation(t, s.invAdmin, inv1, evt1, raw1), Final: true,
		}
		check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, d1, inbox.Missing)
		}))
		var case1 uuid.UUID
		check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
			WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=$2`,
			mailsub.LogicalConsumer, seq1).Scan(&case1))

		callsBefore := s.mailSrv.callsTotal()
		check(t, inbox.Redrive(ctx, s.mailWorkerPool, case1, deliveries.Handler()))
		expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$2)
			AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$3 AND status='pending' AND attempt_count=0)
			AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND state='available')`, evt1, case1, inv1)

		s.runMailWorkerUntil(t, `SELECT status='sent' AND attempt_count=1 FROM app.mail_deliveries WHERE source_id=$1`, inv1)
		var del1 string
		check(t, s.mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv1).Scan(&del1))
		if sent, ok := s.mailSrv.byKey(del1); !ok || len(sent.To) != 1 || sent.To[0] != firstEmail || s.mailSrv.callsTotal() != callsBefore+1 {
			t.Fatalf("unexpected delivered email after redrive: ok=%v msg=%+v calls=%d", ok, sent, s.mailSrv.callsTotal())
		}

		err = inbox.Redrive(ctx, s.mailWorkerPool, case1, deliveries.Handler())
		if !errors.Is(err, inbox.ErrQuarantineClosed) {
			t.Fatalf("second Redrive = %v, want ErrQuarantineClosed", err)
		}
		if s.mailSrv.callsTotal() != callsBefore+1 {
			t.Fatalf("repeat redrive caused extra email sends: %d", s.mailSrv.callsTotal()-callsBefore)
		}
	})

	t.Run("concurrent_delivery_vs_redrive_and_duplicate_guard", func(t *testing.T) {
		const secondEmail = "race-advisory@example.test"
		inv2, evt2, seq2 := s.createAndPublish(t, secondEmail)
		raw2, err := invStream.GetMsg(ctx, seq2)
		check(t, err)
		deliv2 := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: seq2,
			Message: event.Message{Subject: raw2.Subject, Data: raw2.Data}, Final: true,
		}
		check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, deliv2, inbox.Exhausted)
		}))
		var case2 uuid.UUID
		check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
			WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=$2`,
			mailsub.LogicalConsumer, seq2).Scan(&case2))

		startRace := make(chan struct{})
		var wg sync.WaitGroup
		var ordinaryErr, redriveErr error
		wg.Go(func() {
			<-startRace
			ordinaryErr = inbox.Process(ctx, s.mailWorkerPool, deliv2, deliveries.Handler())
		})
		wg.Go(func() {
			<-startRace
			redriveErr = inbox.Redrive(ctx, s.mailWorkerPool, case2, deliveries.Handler())
		})
		close(startRace)
		wg.Wait()
		if ordinaryErr != nil || redriveErr != nil {
			t.Fatalf("concurrent delivery vs redrive failed: ordinaryErr=%v redriveErr=%v", ordinaryErr, redriveErr)
		}
		expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$2)
			AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$3 AND status='pending' AND attempt_count=0)
			AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$3)))`,
			evt2, case2, inv2)

		var del2 string
		check(t, s.mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv2).Scan(&del2))
		_, err = s.mailAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=1
			WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
		check(t, err)
		callsBeforeDrop := s.mailSrv.callsTotal()
		s.mailSrv.queue(del2, stubMailAction{dropAfterAccept: true})
		s.runMailWorkerUntil(t, `SELECT d.status='pending' AND d.attempt_count=1 AND d.last_error_code='mail_retryable'
			AND j.state='discarded' AND j.attempt=1 FROM app.mail_deliveries d
			JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, del2)
		callsAfterDrop := s.mailSrv.callsTotal()
		if sent, ok := s.mailSrv.byKey(del2); !ok || len(sent.To) != 1 || sent.To[0] != secondEmail || callsAfterDrop != callsBeforeDrop+1 {
			t.Fatalf("lost response should leave one accepted mail for invitation, calls=%d", callsAfterDrop)
		}

		var origSendBy time.Time
		check(t, s.mailAdmin.QueryRow(ctx, "SELECT send_by FROM app.mail_deliveries WHERE delivery_id=$1", del2).Scan(&origSendBy))

		check(t, inbox.Process(ctx, s.mailWorkerPool, deliv2, deliveries.Handler()))
		dupEvt2 := uuid.NewV7()
		dupMsg2, err := contract.EncodeCreated(dupEvt2.String(), inv2, time.Now().UTC().Add(time.Minute))
		check(t, err)
		check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, inbox.Delivery{
				LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 99, Message: dupMsg2, Final: true,
			}, inbox.Exhausted)
		}))
		var dupCase uuid.UUID
		check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
			WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=99`, mailsub.LogicalConsumer).Scan(&dupCase))
		var logs probe.SyncBuffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		defer slog.SetDefault(previous)
		if err := inbox.Redrive(ctx, s.mailWorkerPool, dupCase, deliveries.Handler()); !errors.Is(err, inboxmail.ErrTerminalJob) {
			t.Fatalf("redrive with discarded mail returned %v", err)
		}
		duplicates := 0
		for line := range strings.Lines(logs.String()) {
			var entry struct {
				Message string `json:"msg"`
				Level   string `json:"level"`
				EventID string `json:"event_id"`
			}
			check(t, json.Unmarshal([]byte(line), &entry))
			if entry.Message == "mail_delivery_duplicate" {
				if entry.Level != "INFO" || entry.EventID != dupEvt2.String() {
					t.Fatalf("mail delivery duplicate diagnostic = %+v", entry)
				}
				duplicates++
			}
		}
		if duplicates != 1 {
			t.Fatalf("duplicate diagnostics = %d, want 1", duplicates)
		}
		expect(t, s.mailAdmin, `SELECT resolution_state='investigating'
			AND NOT EXISTS (SELECT FROM app.inbox WHERE event_id=$1)
			FROM app.inbox_quarantine WHERE quarantine_id=$2`, dupEvt2.String(), dupCase)
		expect(t, s.mailAdmin, `SELECT count(*)=1 AND bool_and(delivery_id=$1 AND send_by=$2 AND status='pending'
			AND attempt_count=1 AND last_error_code='mail_retryable') FROM app.mail_deliveries WHERE source_id=$3`,
			del2, origSendBy, inv2)
		expect(t, s.mailAdmin, `SELECT count(*)=1 AND bool_and(state='discarded' AND attempt=1) FROM app.river_job WHERE queue='mail'
			AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
		if s.mailSrv.callsTotal() != callsAfterDrop {
			t.Fatalf("replay or redrive resumed mail: calls=%d want %d", s.mailSrv.callsTotal(), callsAfterDrop)
		}
	})
}
