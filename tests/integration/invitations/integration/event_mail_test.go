//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendremote"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/events/contract"
	mailsource "example.com/backend/tests/integration/invitations/events/mail/source"
	mailsub "example.com/backend/tests/integration/invitations/events/mail/subscriber"
	"example.com/backend/tests/integration/invitations/events/producer"
	relayworker "example.com/backend/tests/integration/invitations/events/worker"
	"example.com/backend/tests/integration/invitations/internal/api"
	"example.com/backend/tests/integration/invitations/internal/svc"
	invmailv1 "example.com/backend/tests/integration/invitations/rpc/gen/invitationsmailv1"
)

type eventMailSuite struct {
	cluster        *pgtest.Cluster
	brokerSrv      *broker.Server
	mailSrv        *resendStub
	invAdmin       *pgx.Conn
	mailAdmin      *pgx.Conn
	invAppPool     *pgxpool.Pool
	invWorkerPool  *pgxpool.Pool
	mailWorkerPool *pgxpool.Pool
	apiServer      *httptest.Server
	adminToken     string
	certDir        string
	rpcAddr        string
	sourceBin      string
	sourceCfgPath  string
	rpcServer      *probe.Process
	workerConn     *grpc.ClientConn
	sourceClient   invmailv1.InvitationsMailServiceClient
	publisher      *jetstream.Client
	recovery       *jetstream.Client
	resendClient   *resend.Client
	mailRunner     runner.Subscriber[runner.Config]
	generation     string
}

func newEventMailSuite(t *testing.T) *eventMailSuite {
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

	issuer := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	teamID := uuid.New().String()
	accountID := uuid.New().String()
	_, err := invAdmin.Exec(t.Context(), "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", issuer.Issuer, accountID)
	check(t, err)
	_, err = invAdmin.Exec(t.Context(), `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, teamID, accountID)
	check(t, err)

	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuer.Issuer, Roots: issuer.Roots, Now: issuer.Now,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 65536,
	})
	check(t, err)
	t.Cleanup(trust.Close)

	inv, resources := openProfile(t, invAppPool, svc.WithDelivery(producer.Attach))
	serviceCtx, err := newServiceContext(4096, trust, identity.Profile{ClientID: "team-web", Audience: "team-api"}, teamID, inv)
	check(t, err)
	ready := func(ctx context.Context) bool { return resources.CheckAccess(ctx) == nil }
	apiServer := mountInvitations(t, serviceCtx, ready, new(atomic.Int32))
	adminToken := issuer.Access(t, "admin", "s1", "team-api")

	certDir := t.TempDir()
	check(t, mtls.WriteServer(certDir, "invitations-mail.test", time.Now(), "mail-worker.test", "intruder.test"))
	rpcAddr := freeAddress(t)
	sourceBin := buildBinary(t, "mail-source", "../events/cmd/mail-source")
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

	brokerSrv := broker.StartInvitations(t)
	mailSrv := startResendStub(t)
	resendClient := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))

	s := &eventMailSuite{
		cluster:        cluster,
		brokerSrv:      brokerSrv,
		mailSrv:        mailSrv,
		invAdmin:       invAdmin,
		mailAdmin:      mailAdmin,
		invAppPool:     invAppPool,
		invWorkerPool:  invWorkerPool,
		mailWorkerPool: mailWorkerPool,
		apiServer:      apiServer,
		adminToken:     adminToken,
		certDir:        certDir,
		rpcAddr:        rpcAddr,
		sourceBin:      sourceBin,
		sourceCfgPath:  sourceCfgPath,
		publisher:      connect(t, brokerSrv, broker.Publisher),
		recovery:       connect(t, brokerSrv, broker.Recovery),
		resendClient:   resendClient,
		mailRunner:     mailsub.Runner(),
		generation:     uuid.New().String(),
	}

	s.rpcServer = s.startMailRPC(t)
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
	s.workerConn = workerConn
	s.sourceClient = invmailv1.NewInvitationsMailServiceClient(workerConn)

	readyCtx, finishStartup := context.WithTimeout(t.Context(), 10*time.Second)
	defer finishStartup()
	awaitCondOrDone(t, readyCtx, "mail RPC ready", s.rpcServer.Done(), s.rpcServer.Wait, func() bool {
		return rpcclient.Ready(readyCtx, s.workerConn)
	})
	return s
}

func (s *eventMailSuite) startMailRPC(t *testing.T) *probe.Process {
	t.Helper()
	return probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, s.sourceBin, "-f", s.sourceCfgPath)
}

func (*eventMailSuite) stopProc(t *testing.T, p *probe.Process) string {
	t.Helper()
	if err := p.Stop(); err != nil {
		t.Fatalf("child process exited with error: %v\n%s", err, p.Output())
	}
	return p.Output()
}

func (s *eventMailSuite) mailRunnerConfig() runner.Config {
	return runner.Config{
		Postgres:        s.cluster.Config("mail_worker"),
		JetStream:       s.brokerSrv.Config(broker.MailSubscriber),
		LogicalConsumer: mailsub.LogicalConsumer,
		Durable:         mailsub.DefaultDurable,
		Generation:      s.generation,
	}
}

func (s *eventMailSuite) postInvitation(t *testing.T, idemKey, recipient string) string {
	t.Helper()
	body, err := json.Marshal(api.CreateInvitationRequest{Email: new(recipient)})
	check(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.apiServer.URL+"/v1/invitations", bytes.NewReader(body))
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+s.adminToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
	resp, err := s.apiServer.Client().Do(req)
	check(t, err)
	defer resp.Body.Close()
	var created struct {
		ID string `json:"id"`
	}
	if resp.StatusCode != http.StatusCreated || json.UnmarshalRead(resp.Body, &created) != nil ||
		resp.Header.Get("Location") != "/v1/invitations/"+created.ID {
		t.Fatalf("POST /v1/invitations status=%d loc=%q id=%q", resp.StatusCode, resp.Header.Get("Location"), created.ID)
	}
	return created.ID
}

func (s *eventMailSuite) eventIDFor(t *testing.T, invID string) string {
	t.Helper()
	_, id := invitationJob(t, s.invAdmin, invID)
	return id
}

func invitationJob(t *testing.T, db *pgx.Conn, invID string) (int64, string) {
	t.Helper()
	rows, err := db.Query(t.Context(), "SELECT id,args FROM app.river_job WHERE queue='publish'")
	check(t, err)
	defer rows.Close()
	var found int64
	var id string
	for rows.Next() {
		var jobID int64
		var j outbox.PublishEvent
		check(t, rows.Scan(&jobID, &j))
		p, err := j.Open(jobID)
		check(t, err)
		if p.Entity != invID {
			continue
		}
		if found != 0 || p.Subject != string(contract.Created) || p.Stream != contract.Stream {
			t.Fatal("duplicate or misrouted invitation", invID)
		}
		found, id = jobID, p.ID
	}
	check(t, rows.Err())
	if found == 0 {
		t.Fatal("missing invitation", invID)
	}
	return found, id
}

func (s *eventMailSuite) deliveryIDFor(t *testing.T, invID string) string {
	t.Helper()
	var d string
	check(t, s.mailAdmin.QueryRow(t.Context(), "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&d))
	return d
}

func (s *eventMailSuite) runRelayUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return broker.RunRelay(runCtx, s.invWorkerPool, relayworker.Relay(), nil, s.publisher.Publish)
	})
	awaitSQLOrDone(t, t.Context(), s.invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func (s *eventMailSuite) runSubscriberUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return s.mailRunner.Run(runCtx, s.mailRunnerConfig())
	})
	awaitSQLOrDone(t, t.Context(), s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func runRemoteMail(ctx context.Context, pool *pgxpool.Pool, sender *resend.Client, source invmailv1.InvitationsMailServiceClient, count int) error {
	return mailworker.Run(ctx, &mailworker.Worker{
		Pool: pool, Sender: sender, PrepareTimeout: 1500 * time.Millisecond, SendTimeout: sender.Timeout(),
		Source: mailworker.RemoteSource(func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			return mailsource.Prepare(ctx, source, d)
		}),
	}, count, nil, nil)
}

func (s *eventMailSuite) runMailWorkerUntil(t *testing.T, workers int, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return runRemoteMail(runCtx, s.mailWorkerPool, s.resendClient, s.sourceClient, workers)
	})
	awaitSQLOrDone(t, t.Context(), s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func TestInvitationsEventMail(t *testing.T) {
	s := newEventMailSuite(t)
	t.Run("delivery", func(t *testing.T) {
		t.Run("schemaAndBoundaryAccess", s.testSchemaAndBoundaryAccess)
		t.Run("happyPathMatchAndUnlockedPrepare", s.testHappyPathMatchAndUnlockedPrepare)
		t.Run("specConflictQuarantine", s.testSpecConflictQuarantine)
		t.Run("sourceOutageRecoversAutomatically", s.testSourceOutageRecoversAutomatically)
		t.Run("revokedAndMissingInvitations", s.testRevokedAndMissingInvitations)
		t.Run("subscriberAndWorkerBinaries", s.testSubscriberAndWorkerBinaries)
		t.Run("subscriberReadiness", s.testSubscriberReadiness)
	})
	t.Run("quarantine_redrive", func(t *testing.T) {
		s.resetRestoreState(t)
		s.testEventMailQuarantineRedrive(t)
	})
	t.Run("independent_restore", func(t *testing.T) {
		s.resetRestoreState(t)
		s.testEventMailIndependentRestore(t)
	})
}

func (s *eventMailSuite) testSchemaAndBoundaryAccess(t *testing.T) {
	ctx := t.Context()
	for _, permission := range []struct {
		privilege, login string
		ready            bool
	}{
		{"INSERT (args) ON app.river_job", "invitations_app", true},
		{"INSERT ON app.request_receipt", "invitations_app", true},
		{"SELECT (email) ON app.invitations", "invitations_app", true},
		{"SELECT ON app.invitation_mail_source", "invitations_reader", false},
	} {
		_, err := s.invAdmin.Exec(ctx, "REVOKE "+permission.privilege+" FROM "+permission.login)
		check(t, err)
		ready := rpcclient.Ready(ctx, s.workerConn)
		_, err = s.invAdmin.Exec(ctx, "GRANT "+permission.privilege+" TO "+permission.login)
		check(t, err)
		if ready != permission.ready || !rpcclient.Ready(ctx, s.workerConn) {
			t.Fatalf("mail data RPC readiness without %s: %v", permission.privilege, ready)
		}
	}
	invVerify, err := os.ReadFile("../events/verify.sql")
	check(t, err)
	expect(t, s.invAdmin, string(invVerify))
	mutTx, err := s.invAdmin.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, mutTx)
	}()
	_, err = mutTx.Exec(ctx, "CREATE TABLE app.mail_deliveries (delivery_id uuid)")
	check(t, err)
	var invVerifyWithMail bool
	check(t, mutTx.QueryRow(ctx, string(invVerify)).Scan(&invVerifyWithMail))
	check(t, mutTx.Rollback(ctx))
	if invVerifyWithMail {
		t.Fatal("events/verify.sql passed while app.mail_deliveries existed")
	}
	out, err := s.cluster.Migration(t, "../events/mail", "mail").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "applied=0" {
		t.Fatalf("recheck mail grants: %v %s", err, out)
	}

	crossCfg := s.cluster.Config("mail_worker")
	crossCfg.Database = "invitations"
	crossCtx, crossCancel := context.WithTimeout(ctx, 5*time.Second)
	defer crossCancel()
	if badPool, err := postgres.NewWorkerPool(crossCtx, "invitations", crossCfg); err == nil {
		badPool.Close()
		t.Fatal("mail_worker connected to invitations database")
	}

	intruderConn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10,
		rpcclient.Target{Target: s.rpcAddr, TimeoutMillis: 1000},
		peer.TLS{
			CAFile:   filepath.Join(s.certDir, "ca.pem"),
			CertFile: filepath.Join(s.certDir, "intruder.test.pem"),
			KeyFile:  filepath.Join(s.certDir, "intruder.test.key"),
		},
		"invitations-mail.test",
	)
	check(t, err)
	defer intruderConn.Close()
	if _, err := invmailv1.NewInvitationsMailServiceClient(intruderConn).GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(uuid.New().String()),
	}); err == nil {
		t.Fatal("disallowed mTLS peer accessed GetInvitationMailData")
	}
	authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer forbidden"))
	if _, err := s.sourceClient.GetInvitationMailData(authCtx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(uuid.New().String()),
	}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("bearer metadata on ServiceOnly RPC got %v, want Unauthenticated", err)
	}
	if _, err := s.sourceClient.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new("not-a-uuid"),
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID over mTLS got %v, want InvalidArgument", err)
	}

	mailSubClient := connect(t, s.brokerSrv, broker.MailSubscriber)
	denyCtx, cancelDeny := context.WithTimeout(ctx, time.Second)
	_, err = mailSubClient.Bind(denyCtx, jetstream.ConsumerSpec{Stream: contract.Stream, Durable: "AUDIT_INVITATION_CREATED", Subject: string(contract.Created), HandlerBudget: inbox.HandlerBudget})
	cancelDeny()
	if err == nil {
		t.Fatal("mail_sub bound AUDIT_INVITATION_CREATED")
	}

	_, err = s.mailAdmin.Exec(ctx, "REVOKE SELECT ON app.mail_deliveries FROM mail_worker")
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_, _ = s.mailAdmin.Exec(cleanCtx, "GRANT SELECT ON app.mail_deliveries TO mail_worker")
	}()
	if err := s.mailRunner.Run(ctx, s.mailRunnerConfig()); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("subscriber without SELECT on mail_deliveries returned %v, want ErrAccess", err)
	}
	if err := runRemoteMail(ctx, s.mailWorkerPool, s.resendClient, s.sourceClient, 1); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("mail worker without SELECT on mail_deliveries returned %v, want jobs.ErrAccess", err)
	}
	_, err = s.mailAdmin.Exec(ctx, "GRANT SELECT ON app.mail_deliveries TO mail_worker")
	check(t, err)
}

func (s *eventMailSuite) testHappyPathMatchAndUnlockedPrepare(t *testing.T) {
	ctx := t.Context()
	const happyEmail = "happy@example.test"
	happyKey := uuid.New().String()
	happyID := s.postInvitation(t, happyKey, happyEmail)
	if replayed := s.postInvitation(t, happyKey, happyEmail); replayed != happyID {
		t.Fatalf("replay returned %q, want %q", replayed, happyID)
	}
	happyEventID := s.eventIDFor(t, happyID)
	expect(t, s.invAdmin, `SELECT count(*)=1 AND bool_and(args::text NOT LIKE '%'||$1||'%')
		FROM app.river_job WHERE queue='publish' AND args->>'event_id'=$2`, happyEmail, happyEventID)

	s.runRelayUntil(t, `SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
		AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE args->>'event_id'=$1`, happyEventID)
	var happySeq uint64
	check(t, s.invAdmin.QueryRow(ctx, `SELECT (metadata->'publication'->>'sequence')::bigint
		FROM app.river_job WHERE args->>'event_id'=$1`, happyEventID).Scan(&happySeq))
	stream, err := s.recovery.JS.Stream(ctx, contract.Stream)
	check(t, err)
	rawHappy, err := stream.GetMsg(ctx, happySeq)
	check(t, err)
	wantHappyData := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), happyID)
	happyMeta, body, err := event.Decode(rawHappy.Data)
	check(t, err)
	if happyMeta.ID != happyEventID || happyMeta.Subject != rawHappy.Subject || bytes.Contains(rawHappy.Data, []byte(happyEmail)) || !bytes.Equal(body, wantHappyData) {
		t.Fatal("stream payload leaked PII or differed from invitation ID")
	}

	happyOccurredAt := happyMeta.OccurredAt
	s.runSubscriberUntil(t, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending'
			AND delivery_key='invitation:'||$2::text AND send_by = $3::timestamptz + interval '24 hours')
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND state='available'
			AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$2)))`,
		happyEventID, happyID, happyOccurredAt)

	happyDelivery := inbox.Delivery{
		LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: happySeq,
		Message: event.Message{Subject: rawHappy.Subject, Data: rawHappy.Data},
	}
	deliveries, err := mailsub.New()
	check(t, err)
	check(t, pgx.BeginFunc(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := deliveries.Match(ctx, tx, happyDelivery)
		if err != nil || !ok {
			t.Fatalf("deliveries.Match pending = (%v, %v), want (true, nil)", ok, err)
		}
		return nil
	}))

	unappliedEvt := uuid.NewV7()
	unappliedInv := uuid.New().String()
	unappliedMsg, err := contract.EncodeCreated(unappliedEvt.String(), unappliedInv, time.Now())
	check(t, err)
	check(t, pgx.BeginFunc(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := deliveries.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: 99,
			Message: unappliedMsg,
		})
		if err != nil || ok {
			t.Fatalf("deliveries.Match unapplied = (%v, %v), want (false, nil)", ok, err)
		}
		if _, err := deliveries.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: 99,
			Message: event.Message{Subject: string(contract.Created), Data: []byte{0xff}},
		}); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("deliveries.Match invalid = %v, want event.ErrInvalid", err)
		}
		mismatch, err := contract.EncodeCreated(happyEventID, unappliedInv, happyOccurredAt)
		check(t, err)
		if _, err := deliveries.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: happySeq,
			Message: mismatch,
		}); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("deliveries.Match inbox conflict = %v, want inbox.ErrConflict", err)
		}
		return nil
	}))
	for _, tc := range []struct {
		name string
		sql  string
		want error
	}{
		{"missing_delivery", "DELETE FROM app.mail_deliveries WHERE source_id=$1", inbox.ErrConflict},
		{"wrong_source_kind", "UPDATE app.mail_deliveries SET source_kind='other' WHERE source_id=$1", inbox.ErrConflict},
		{"wrong_source_id", "UPDATE app.mail_deliveries SET source_id=gen_random_uuid() WHERE source_id=$1", inbox.ErrConflict},
		{"wrong_template", "UPDATE app.mail_deliveries SET template_name='other' WHERE source_id=$1", inbox.ErrConflict},
		{"wrong_template_version", "UPDATE app.mail_deliveries SET template_version=2 WHERE source_id=$1", inbox.ErrConflict},
		{"pending_wrong_job", "UPDATE app.river_job SET kind='other' WHERE args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)", inbox.ErrUncertain},
		{"pending_wrong_queue", "UPDATE app.river_job SET queue='other' WHERE args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)", inbox.ErrUncertain},
		{"pending_missing_job", "DELETE FROM app.river_job WHERE queue='mail' AND args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)", inbox.ErrUncertain},
	} {
		tx, err := s.mailAdmin.Begin(ctx)
		check(t, err)
		_, err = tx.Exec(ctx, tc.sql, happyID)
		check(t, err)
		ok, matchErr := deliveries.Match(ctx, tx, happyDelivery)
		check(t, tx.Rollback(ctx))
		if ok || !errors.Is(matchErr, tc.want) {
			t.Fatalf("deliveries.Match %s = (%v, %v), want (false, %v)", tc.name, ok, matchErr, tc.want)
		}
	}

	happyDelID := s.deliveryIDFor(t, happyID)
	var prepareSawUnlocked atomic.Bool
	reg := jobs.NewRegistry()
	jobs.RegisterWorker(reg, 1, &mailworker.Worker{
		Pool:   s.mailWorkerPool,
		Sender: s.resendClient,
		Source: mailworker.RemoteSource(func(pctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			lockTx, err := s.mailWorkerPool.Begin(pctx)
			if err != nil {
				return mailworker.Prepared{}, err
			}
			var locked int
			lockErr := lockTx.QueryRow(pctx, "SELECT 1 FROM app.mail_deliveries WHERE delivery_id=$1 FOR UPDATE NOWAIT", d.ID).Scan(&locked)
			_ = lockTx.Rollback(pctx)
			if lockErr != nil {
				return mailworker.Prepared{}, lockErr
			}
			prepareSawUnlocked.Store(true)
			reply, err := s.sourceClient.GetInvitationMailData(pctx, &invmailv1.GetInvitationMailDataRequest{InvitationId: new(d.SourceID)})
			if err != nil {
				return mailworker.Prepared{}, err
			}
			return mailworker.Ready(reply.GetRecipientEmail(), mailtemplate.Rendered{
				Subject: "Invitation",
				Text:    "Invitation ID: " + d.SourceID,
				HTML:    "<p>" + d.SourceID + "</p>",
			}), nil
		}),
		PrepareTimeout: 1500 * time.Millisecond,
		SendTimeout:    2 * time.Second,
	})
	outsideDone, outsideErrFn, stopOutside := startBackground(t, ctx, func(runCtx context.Context) error {
		return jobs.Run(runCtx, s.mailWorkerPool, reg)
	})
	awaitSQLOrDone(t, ctx, s.mailAdmin, outsideDone, outsideErrFn, 15*time.Second, 25*time.Millisecond, `SELECT d.status='sent' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.attempt_count=1 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, happyDelID)
	check(t, stopOutside())
	if !prepareSawUnlocked.Load() {
		t.Fatal("Prepare did not confirm app.mail_deliveries row was unlocked during Prepare")
	}
	sentHappy, ok := s.mailSrv.byKey(happyDelID)
	if !ok || len(sentHappy.To) != 1 || sentHappy.To[0] != happyEmail || !strings.Contains(sentHappy.Text, happyID) {
		t.Fatalf("unexpected happy email: ok=%v msg=%+v", ok, sentHappy)
	}
	calls := s.mailSrv.callsTotal()
	if s.mailSrv.callsFor(happyDelID) != 1 {
		t.Fatal("expected a single original provider request")
	}
	removeCompletedMailJob(t, s.mailAdmin, happyDelID)
	if replayed := s.postInvitation(t, happyKey, happyEmail); replayed != happyID {
		t.Fatal("create replay returned a different invitation after mail job cleanup")
	}
	expect(t, s.invAdmin, `SELECT (SELECT count(*) FROM app.request_receipt WHERE idempotency_key=$1)=1
		AND count(*)=1 AND bool_and(state='completed' AND args->>'event_id'=$2
			AND (metadata->'publication'->>'sequence')::bigint=$3)
		FROM app.river_job WHERE queue='publish' AND args->>'event_id'=$2`,
		happyKey, s.eventIDFor(t, happyID), happySeq)

	observer := connect(t, s.brokerSrv, broker.MailSubscriber)
	consumer, err := observer.JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	done, errFn, stop := startBackground(t, ctx, func(runCtx context.Context) error {
		return s.mailRunner.Run(runCtx, s.mailRunnerConfig())
	})
	provisioner := connect(t, s.brokerSrv, broker.Provisioner)
	streamCfg := stream.CachedInfo().Config
	origDuplicates := streamCfg.Duplicates
	streamCfg.Duplicates = 150 * time.Millisecond
	_, err = provisioner.JS.UpdateStream(ctx, streamCfg)
	check(t, err)
	_, err = stream.Info(ctx)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cleanCancel := cleanupCtx(t)
		defer cleanCancel()
		streamCfg.Duplicates = origDuplicates
		_, _ = provisioner.JS.UpdateStream(cleanCtx, streamCfg)
	})
	republish := func(previous uint64, data []byte) uint64 {
		t.Helper()
		prev, err := stream.GetMsg(ctx, previous)
		check(t, err)
		var sequence uint64
		awaitCondOrDone(t, ctx, "new physical position for the same event", done, errFn, func() bool {
			if time.Since(prev.Time) < stream.CachedInfo().Config.Duplicates {
				return false
			}
			ack, err := s.publisher.Publish(ctx, contract.Stream, &nats.Msg{
				Subject: rawHappy.Subject, Header: rawHappy.Header, Data: data,
			})
			check(t, err)
			sequence = ack.Sequence
			return !ack.Duplicate && sequence > previous
		})
		return sequence
	}
	seq := republish(happySeq, rawHappy.Data)
	awaitCondOrDone(t, ctx, "mail acknowledged the duplicate", done, errFn, func() bool {
		cur, err := consumer.Info(ctx)
		return err == nil && cur.AckFloor.Stream == seq && cur.NumAckPending == 0
	})
	expect(t, s.mailAdmin, `SELECT NOT EXISTS(SELECT FROM app.inbox_quarantine WHERE event_id=$1)`, happyEventID)
	changed := protowire.AppendVarint(protowire.AppendTag(bytes.Clone(rawHappy.Data), 99, protowire.VarintType), 1)
	conflictSeq := republish(seq, changed)
	awaitSQLOrDone(t, ctx, s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond,
		`SELECT count(*)=1 FROM app.inbox_quarantine WHERE event_id=$1 AND stream_sequence=$2
			AND logical_consumer=$3 AND failure_code='conflict'`, happyEventID, conflictSeq, mailsub.LogicalConsumer)
	check(t, stop())
	expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 AND bool_and(stream_sequence=$1 AND logical_consumer=$2)
			FROM app.inbox WHERE event_id=$3)
		AND NOT EXISTS(SELECT FROM app.river_job WHERE queue='mail')
		AND count(*)=1 AND bool_and(delivery_id=$4 AND status='sent' AND provider_message_id=$5
			AND send_by=$6::timestamptz + interval '24 hours' AND attempt_count=1)
		FROM app.mail_deliveries WHERE source_id=$7`,
		happySeq, mailsub.LogicalConsumer, happyEventID, happyDelID, sentHappy.ID, happyOccurredAt, happyID)
	if s.mailSrv.callsTotal() != calls {
		t.Fatal("replay contacted the provider again")
	}
	check(t, pgx.BeginFunc(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := deliveries.Match(ctx, tx, happyDelivery)
		if err != nil || !ok {
			t.Fatalf("deliveries.Match sent = (%v, %v), want (true, nil)", ok, err)
		}
		return nil
	}))
}

func (s *eventMailSuite) testSpecConflictQuarantine(t *testing.T) {
	ctx := t.Context()
	specConflictInvID := uuid.New().String()
	_, err := s.mailAdmin.Exec(ctx, `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES ($1, $2, 'other_kind', $3, 'invitation', 1, now() + interval '1 hour')`,
		uuid.NewV7(), "invitation:"+specConflictInvID, specConflictInvID)
	check(t, err)
	specConflictEvt := uuid.NewV7()
	specConflictMsg, err := contract.EncodeCreated(specConflictEvt.String(), specConflictInvID, time.Now())
	check(t, err)
	specAck, err := broker.Send(ctx, s.publisher, contract.Stream, specConflictMsg)
	check(t, err)
	s.runSubscriberUntil(t, `SELECT count(*)=1 FROM app.inbox_quarantine
		WHERE event_id=$1 AND failure_code='conflict' AND stream_sequence=$2`, specConflictEvt.String(), specAck.Sequence)
	expect(t, s.mailAdmin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)`, specConflictEvt.String())
}

func (s *eventMailSuite) testSourceOutageRecoversAutomatically(t *testing.T) {
	ctx := t.Context()
	const rpcDownEmail = "rpc-down@example.test"
	rpcDownID := s.postInvitation(t, uuid.New().String(), rpcDownEmail)
	rpcDownEventID := s.eventIDFor(t, rpcDownID)
	s.runRelayUntil(t, `SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, rpcDownEventID)

	dir := t.TempDir()
	outageAddr := freeAddress(t)
	outageCfgPath := writeJSONFile(t, dir, "outage-mail-source.yaml", pgpeer.Config{
		Postgres: s.cluster.Config("invitations_reader"),
		RPC: peerapi.Config{
			Server: service.Server{ListenOn: outageAddr, TimeoutMillis: 2000, MaxBytes: 64 << 10, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
			TLS: peer.TLS{
				CAFile:   filepath.Join(s.certDir, "ca.pem"),
				CertFile: filepath.Join(s.certDir, "server.pem"),
				KeyFile:  filepath.Join(s.certDir, "server.key"),
			},
			AllowedPeers: []string{"mail-worker.test"},
		},
	})
	cmd := resendremote.Command("mail", "worker.yaml", "invitations", invmailv1.NewInvitationsMailServiceClient, mailsource.Prepare)
	cfg := resendremote.Config{
		Mail:   s.mailSrv.config("Invitations <no-reply@example.test>"),
		Source: resendremote.SourceConfig{Target: outageAddr, ServerName: "invitations-mail.test", TimeoutMillis: 1500},
		WorkloadTLS: peer.TLS{
			CAFile:   filepath.Join(s.certDir, "ca.pem"),
			CertFile: filepath.Join(s.certDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(s.certDir, "mail-worker.test.key"),
		},
	}

	s.runSubscriberUntil(t, `SELECT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)
		AND EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$2 AND status='pending')`, rpcDownEventID, rpcDownID)
	rpcDownDelID := s.deliveryIDFor(t, rpcDownID)
	callsBeforeRPCDown := s.mailSrv.callsTotal()
	signals := make(chan func(context.Context) bool, 1)
	done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
		runner := jobs.Runner{BeforeIntake: func(_ context.Context, ready func(context.Context) bool) error {
			signals <- ready
			return nil
		}}
		return runner.RunWithPool(runCtx, s.mailWorkerPool, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
			assemble, err := cmd.Prepare(startup, cfg, life)
			if err != nil {
				return nil, err
			}
			return assemble(startup, pool, life)
		})
	})
	awaitSQLOrDone(t, ctx, s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT d.status='pending'
		AND d.last_error_code='mail_source_unavailable' AND d.attempt_count>=1
		AND j.state IN ('retryable', 'available')
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, rpcDownDelID)
	var ready func(context.Context) bool
	select {
	case ready = <-signals:
	default:
		t.Fatal("worker received a job before publishing readiness")
	}
	if ready(ctx) {
		t.Fatal("event worker became ready without Mail Data RPC")
	}
	if s.mailSrv.callsTotal() != callsBeforeRPCDown {
		t.Fatalf("unavailable owner RPC still contacted mail provider (%d calls)", s.mailSrv.callsTotal()-callsBeforeRPCDown)
	}

	outageProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, s.sourceBin, "-f", outageCfgPath)
	awaitCondOrDone(t, ctx, "mail RPC recovered", outageProc.Done(), outageProc.Wait, func() bool {
		return ready(ctx)
	})
	awaitSQLOrDone(t, ctx, s.mailAdmin, done, errFn, 30*time.Second, 25*time.Millisecond,
		`SELECT d.status='sent' AND d.last_error_code IS NULL AND j.attempt>=2 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1`, rpcDownDelID)
	check(t, stopRun())
	if ready(ctx) {
		t.Fatal("stopped event worker remained ready")
	}
	if sent, ok := s.mailSrv.byKey(rpcDownDelID); !ok || !slices.Equal(sent.To, []string{rpcDownEmail}) || s.mailSrv.callsFor(rpcDownDelID) != 1 {
		t.Fatalf("rpc-down recovery email missing: ok=%v msg=%+v", ok, sent)
	}
}

func (s *eventMailSuite) testRevokedAndMissingInvitations(t *testing.T) {
	ctx := t.Context()
	const revokedPreEmail = "revoked-pre@example.test"
	revokedPreID := s.postInvitation(t, uuid.New().String(), revokedPreEmail)
	revokedPreEventID := s.eventIDFor(t, revokedPreID)
	s.runRelayUntil(t, `SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, revokedPreEventID)
	s.runSubscriberUntil(t, `SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, revokedPreID)
	revokedPreDelID := s.deliveryIDFor(t, revokedPreID)
	_, err := s.invAdmin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revokedPreID)
	check(t, err)
	revokedReply, err := s.sourceClient.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(revokedPreID),
	})
	check(t, err)
	if revokedReply.GetStatus() != invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED || revokedReply.RecipientEmail != nil {
		t.Fatalf("revoked RPC reply leaked email or wrong status: %+v", revokedReply)
	}
	callsBeforeRevokedPre := s.mailSrv.callsTotal()
	s.runMailWorkerUntil(t, 2, `SELECT d.status='cancelled' AND d.last_error_code='revoked'
		AND d.attempt_count=0 AND d.finalized_at IS NOT NULL
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedPreDelID)
	if s.mailSrv.callsTotal() != callsBeforeRevokedPre {
		t.Fatalf("revoked invitation contacted mail provider (%d calls)", s.mailSrv.callsTotal()-callsBeforeRevokedPre)
	}

	missingEvtID := uuid.NewV7()
	missingInvID := uuid.New().String()
	missingMsg, err := contract.EncodeCreated(missingEvtID.String(), missingInvID, time.Now())
	check(t, err)
	_, err = broker.Send(ctx, s.publisher, contract.Stream, missingMsg)
	check(t, err)
	s.runSubscriberUntil(t, `SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, missingInvID)
	missingDelID := s.deliveryIDFor(t, missingInvID)
	callsBeforeMissing := s.mailSrv.callsTotal()
	s.runMailWorkerUntil(t, 2, `SELECT d.status='cancelled' AND d.last_error_code='not_found'
		AND d.attempt_count=0 AND d.finalized_at IS NOT NULL
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, missingDelID)
	if s.mailSrv.callsTotal() != callsBeforeMissing {
		t.Fatalf("missing invitation contacted mail provider (%d calls)", s.mailSrv.callsTotal()-callsBeforeMissing)
	}
}

func (s *eventMailSuite) testSubscriberAndWorkerBinaries(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	subBin := buildBinary(t, "mail-subscriber", "../events/mail/cmd/subscriber")
	subCfgPath := writeJSONFile(t, dir, "mail-subscriber.yaml", map[string]any{
		"Postgres":        s.cluster.Config("mail_worker"),
		"JetStream":       s.brokerSrv.Config(broker.MailSubscriber),
		"LogicalConsumer": mailsub.LogicalConsumer,
		"Durable":         mailsub.DefaultDurable,
		"Generation":      s.generation,
	})

	const cmdSubEmail = "cmd-sub@example.test"
	cmdSubID := s.postInvitation(t, uuid.New().String(), cmdSubEmail)
	cmdSubEventID := s.eventIDFor(t, cmdSubID)
	s.runRelayUntil(t, `SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, cmdSubEventID)

	provisioner := connect(t, s.brokerSrv, broker.Provisioner)
	mailSubObs, err := provisioner.JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	infoBeforeCmd, err := mailSubObs.Info(ctx)
	check(t, err)
	if infoBeforeCmd.NumPending != 1 {
		t.Fatalf("expected 1 pending delivery for mail-subscriber binary, got %+v", infoBeforeCmd)
	}

	subProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, subBin, "-f", subCfgPath)
	awaitSQLOrDone(t, ctx, s.mailAdmin, subProc.Done(), subProc.Wait, 15*time.Second, 25*time.Millisecond, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending')`, cmdSubEventID, cmdSubID)
	awaitCondOrDone(t, ctx, "mail-subscriber binary acknowledged delivery", subProc.Done(), subProc.Wait, func() bool {
		cur, err := mailSubObs.Info(ctx)
		return err == nil && cur.Delivered.Consumer == infoBeforeCmd.Delivered.Consumer+1 && cur.NumPending == 0 && cur.NumAckPending == 0
	})
	subLogs := s.stopProc(t, subProc)
	readyIdx := strings.Index(subLogs, "mail_subscriber_ready")
	stopIdx := strings.Index(subLogs, "mail_subscriber_stopping")
	drainIdx := strings.Index(subLogs, "mail_subscriber_drained")
	if readyIdx < 0 || stopIdx <= readyIdx || drainIdx <= stopIdx {
		t.Fatalf("mail-subscriber binary lifecycle order mismatch:\n%s", subLogs)
	}

	cmdSubDelID := s.deliveryIDFor(t, cmdSubID)
	workerBin := buildBinary(t, "mail-worker", "../events/mail/cmd/worker")
	workerCfgPath := writeJSONFile(t, dir, "mail-worker.yaml", map[string]any{
		"Postgres": s.cluster.Config("mail_worker"),
		"Source": map[string]any{
			"Target":        s.rpcAddr,
			"ServerName":    "invitations-mail.test",
			"TimeoutMillis": 1500,
		},
		"WorkloadTLS": peer.TLS{
			CAFile:   filepath.Join(s.certDir, "ca.pem"),
			CertFile: filepath.Join(s.certDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(s.certDir, "mail-worker.test.key"),
		},
		"Mail":       s.mailSrv.config("Invitations <no-reply@example.test>"),
		"MaxWorkers": 2,
	})
	workerProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, workerBin, "-f", workerCfgPath)
	awaitSQLOrDone(t, ctx, s.mailAdmin, workerProc.Done(), workerProc.Wait, 15*time.Second, 25*time.Millisecond, `SELECT d.status='sent' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.attempt_count=1 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, cmdSubDelID)
	workerLogs := s.stopProc(t, workerProc)
	if strings.Contains(workerLogs, cmdSubEmail) {
		t.Fatalf("mail-worker binary logs leaked recipient email:\n%s", workerLogs)
	}
	expect(t, s.mailAdmin, `SELECT NOT EXISTS (SELECT FROM app.river_leader)`)
	if sent, ok := s.mailSrv.byKey(cmdSubDelID); !ok || len(sent.To) != 1 || sent.To[0] != cmdSubEmail {
		t.Fatalf("mail-worker binary email missing: ok=%v msg=%+v", ok, sent)
	}
}

func (s *eventMailSuite) testSubscriberReadiness(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	observer, err := connect(t, s.brokerSrv, broker.MailSubscriber).JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	probes := make(chan func(context.Context) bool, 1)
	spec := mailsub.Runner()
	spec.BeforeIntake = func(_ context.Context, ready func(context.Context) bool) error {
		probes <- ready
		return nil
	}
	done, exit, stop := startBackground(t, ctx, func(run context.Context) error {
		return spec.Run(run, s.mailRunnerConfig())
	})
	var ready func(context.Context) bool
	select {
	case <-done:
		t.Fatalf("subscriber exited before preparation: %v", exit())
	case ready = <-probes:
	}
	awaitCondOrDone(t, ctx, "mail subscriber ready", done, exit, func() bool { return ready(ctx) })
	_, err = s.mailAdmin.Exec(ctx, `REVOKE UPDATE (provider_message_id) ON app.mail_deliveries FROM mail_worker;
		REVOKE SELECT ON app.mail_deliveries FROM mail_worker;
		GRANT SELECT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, status)
			ON app.mail_deliveries TO mail_worker`)
	check(t, err)
	defer func() {
		cleanCtx, cleanCancel := cleanupCtx(t)
		defer cleanCancel()
		_, _ = s.mailAdmin.Exec(cleanCtx, `GRANT SELECT, UPDATE (provider_message_id) ON app.mail_deliveries TO mail_worker`)
	}()
	if !ready(ctx) {
		t.Fatal("subscriber requires delivery worker rights")
	}
	for _, privilege := range []string{
		"SELECT (delivery_id) ON app.mail_deliveries",
		"SELECT (delivery_key) ON app.mail_deliveries",
		"SELECT (status) ON app.mail_deliveries",
		"INSERT (send_by) ON app.mail_deliveries",
		"INSERT (args) ON app.river_job",
	} {
		_, err = s.mailAdmin.Exec(ctx, "REVOKE "+privilege+" FROM mail_worker")
		check(t, err)
		if ready(ctx) {
			t.Fatalf("ready without %s", privilege)
		}
		_, err = s.mailAdmin.Exec(ctx, "GRANT "+privilege+" TO mail_worker")
		check(t, err)
		if !ready(ctx) {
			t.Fatalf("not ready after restoring %s", privilege)
		}
	}
	invID := uuid.NewV7().String()
	for range 2 {
		eventID := uuid.NewV7().String()
		msg, err := contract.EncodeCreated(eventID, invID, time.Now())
		check(t, err)
		ack, err := broker.Send(ctx, s.publisher, contract.Stream, msg)
		check(t, err)
		awaitCondOrDone(t, ctx, "mail event acknowledged", done, exit, func() bool {
			info, err := observer.Info(ctx)
			return err == nil && info.AckFloor.Stream == ack.Sequence && info.NumAckPending == 0
		})
		expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1 AND stream_sequence=$3)
			AND (SELECT count(*)=1 FROM app.mail_deliveries d JOIN app.river_job j
				ON j.args->>'delivery_id'=d.delivery_id::text WHERE d.source_id=$2
				AND d.status='pending' AND j.queue='mail' AND j.state='available')`, eventID, invID, ack.Sequence)
	}
	check(t, stop())
}
