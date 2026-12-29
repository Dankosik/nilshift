//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	netmail "net/mail"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/intent"
	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/examples/invitations/notice"
	platform "example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
	"example.com/backend/internal/platform/mail/smtpworker"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationRequiresNewMail(t *testing.T) {
	s := newDispatchSuite(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	admin := s.admin

	provider, trust, profile := invitationIssuer(t)
	team, account := uuid.New().String(), uuid.New().String()
	_, err := admin.Exec(ctx, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", provider.Issuer, account)
	check(t, err)
	_, err = admin.Exec(ctx, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, team, account)
	check(t, err)
	opened, err := svc.WithMail(producer.Attach, false).Open(s.app)
	check(t, err)
	cleanupResources(t, opened.Close)
	check(t, opened.CheckStartup(ctx))
	service, err := newServiceContext(4096, trust, profile, team, opened.Service())
	check(t, err)
	api := mountInvitations(t, service, opened.Ready, new(atomic.Int32))
	token := provider.Access(t, "admin", "session", profile.Audience)
	invite := func(key, body string) *http.Request {
		t.Helper()
		req := post(t, api, body)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
		return req
	}
	checkState := func(want int) {
		t.Helper()
		expect(t, admin, `SELECT (SELECT count(*) FROM app.invitations) = $1
			AND (SELECT count(*) FROM app.request_receipt) = $1
			AND (SELECT count(*) FROM app.mail_deliveries) = $1
			AND (SELECT count(*) FROM app.river_job) = $1
			AND count(DISTINCT i.id) = $1
			FROM app.invitations i
			JOIN app.request_receipt r ON r.response->>'id' = i.id::text
			JOIN app.mail_deliveries d ON d.source_id = i.id
			JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text`, want)
	}

	first := create(t, api, invite(uuid.New().String(), payload))
	var delivery string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id FROM app.mail_deliveries WHERE source_id=$1", first).Scan(&delivery))
	s.mailSrv.queue(delivery, stubMailAction{status: 422, errorName: "validation_error"})
	s.runUntil(t, s.client, "SELECT status='failed' AND last_error_code='mail_permanent' FROM app.mail_deliveries WHERE delivery_id=$1", delivery)
	if s.mailSrv.callsFor(delivery) != 1 {
		t.Fatal("expected provider rejection")
	}
	send(t, api, request(t, api, "GET", "/readyz", ""), http.StatusOK, "")
	_, err = admin.Exec(ctx, "CREATE UNIQUE INDEX one_notice_per_kind ON app.mail_deliveries (source_kind)")
	check(t, err)
	defer func() {
		cleanCtx, cleanCancel := cleanupCtx(t)
		defer cleanCancel()
		if _, err := admin.Exec(cleanCtx, "DROP INDEX IF EXISTS app.one_notice_per_kind"); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	}()
	next := uuid.New().String()
	reader := oteltest.RecordMetrics(t)
	send(t, api, invite(next, changed), http.StatusServiceUnavailable, "dependency_unavailable")
	checkState(1)
	_, err = admin.Exec(ctx, "DROP INDEX app.one_notice_per_kind")
	check(t, err)
	id := create(t, api, invite(next, changed))
	if replay := create(t, api, invite(next, changed)); replay != id {
		t.Fatalf("replay after rollback returned %q, want %q", replay, id)
	}
	checkState(2)
	outcomes := map[string]int64{}
	for _, p := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
		op, _ := p.Attributes.Value("operation")
		outcome, _ := p.Attributes.Value("op_outcome")
		if op.AsString() != "invitations.create" {
			t.Fatalf("unexpected operation %q", op.AsString())
		}
		outcomes[outcome.AsString()] += p.Value
	}
	if !maps.Equal(outcomes, map[string]int64{"aborted": 1, "created": 1, "replayed": 1}) {
		t.Fatalf("idempotency outcomes after failed enqueue, retry and replay = %v", outcomes)
	}
}

type dispatchSuite struct {
	cluster    *pgtest.Cluster
	admin      *pgx.Conn
	app        *pgxpool.Pool
	pool       *pgxpool.Pool
	enqueue    svc.EnqueueMailTx
	mailSrv    *resendStub
	client     *resend.Client
	mailWorker resendworker.Local
	logs       *probe.SyncBuffer
}

func newDispatchSuite(t *testing.T) *dispatchSuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	admin := connectConn(t, cluster.AdminDSN("invitations"))
	app := openPool(t, "invitations", cluster.Config("invitations_app"))
	pool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))
	enqueue := openProducer(t, app, producer.Attach)

	mailSrv := startResendStub(t)
	client := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))
	logs := captureLogs(t)

	return &dispatchSuite{
		cluster: cluster,
		admin:   admin,
		app:     app,
		pool:    pool,
		enqueue: enqueue,
		mailSrv: mailSrv,
		client:  client,
		mailWorker: resendworker.Local{
			CheckAccess: prepare.CheckSourceAccess,
			PrepareTx:   prepare.Prepare,
		},
		logs: logs,
	}
}

func (s *dispatchSuite) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := s.admin.Exec(t.Context(), query, args...)
	check(t, err)
}

func (s *dispatchSuite) execCleanup(t *testing.T, query string, args ...any) {
	t.Helper()
	cleanCtx, cancel := cleanupCtx(t)
	defer cancel()
	if _, err := s.admin.Exec(cleanCtx, query, args...); err != nil {
		t.Errorf("restore test database: %v", err)
	}
}

func (s *dispatchSuite) assertSQL(t *testing.T, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, s.admin.QueryRow(t.Context(), query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", query)
	}
}

func (s *dispatchSuite) createInvitation(t *testing.T, invID, recipient string) string {
	t.Helper()
	return createInvitationWithMail(t, t.Context(), s.app, s.admin, s.enqueue, invID, recipient)
}

func removeCompletedMailJob(t *testing.T, admin *pgx.Conn, deliveryID string) {
	t.Helper()
	tag, err := admin.Exec(t.Context(), `DELETE FROM app.river_job j USING app.mail_deliveries d
		WHERE j.kind=$1 AND j.queue=$2 AND j.state='completed' AND j.id=d.river_job_id
		AND d.delivery_id=$3 AND d.status='sent' AND d.provider_message_id IS NOT NULL`,
		mailenqueue.Kind, mailenqueue.Queue, deliveryID)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected one completed mail job for a confirmed send")
	}
}

func (s *dispatchSuite) replayableInvitation(t *testing.T) (string, func(time.Time)) {
	t.Helper()
	site := seedSite(t, openDB(t, s.cluster))
	api := site.serveMail(t, false)
	submit := func() string {
		t.Helper()
		return create(t, api, site.signed(t, post(t, api, payload), "admin"))
	}
	invitationID := submit()
	var id string
	check(t, s.admin.QueryRow(t.Context(), "SELECT delivery_id FROM app.mail_deliveries WHERE source_id=$1", invitationID).Scan(&id))
	return id, func(deadline time.Time) {
		t.Helper()
		if submit() != invitationID {
			t.Fatal("terminal delivery replay returned another invitation")
		}
		s.assertSQL(t, `SELECT count(*)=1 AND bool_and(delivery_id=$1 AND send_by=$2)
			AND (SELECT count(*) FROM app.river_job WHERE args->>'delivery_id'=$1::text)=1
			FROM app.mail_deliveries WHERE source_id=$3`, id, deadline, invitationID)
	}
}

func (s *dispatchSuite) runUntil(t *testing.T, sender mailworker.Sender, cond string, args ...any) {
	t.Helper()
	s.awaitDispatch(t, func(runCtx context.Context) error {
		return s.mailWorker.Run(runCtx, s.pool, sender, 2, 2*time.Second)
	}, cond, args...)
}

func (s *dispatchSuite) awaitDispatch(t *testing.T, run func(context.Context) error, cond string, args ...any) {
	t.Helper()
	var ok bool
	check(t, s.admin.QueryRow(t.Context(), cond, args...).Scan(&ok))
	if ok {
		return
	}
	done, errFn, stopRun := startBackground(t, t.Context(), run)
	awaitSQLOrDone(t, t.Context(), s.admin, done, errFn, 15*time.Second, 15*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func TestInvitationDispatch(t *testing.T) {
	s := newDispatchSuite(t)
	t.Run("schemaAndAccessGuards", s.testSchemaAndAccessGuards)
	t.Run("supersededSnooze", s.testSupersededSnooze)
	t.Run("retryAfterLostReply", s.testRetryAfterLostReply)
	t.Run("defaultMailConcurrency", s.testDefaultMailConcurrency)
	t.Run("smtpDispatch", s.testSMTPDispatch)
	t.Run("supersededRefusal", s.testSupersededRefusal)
	t.Run("concurrentSubmission", s.testConcurrentSubmission)
	t.Run("concurrentSubmissionExpires", s.testConcurrentSubmissionExpires)
	t.Run("coreDispatchOutcomesAndRetries", s.testCoreDispatchOutcomesAndRetries)
	t.Run("changedPayloadAfterLostReply", s.testChangedPayloadAfterLostReply)
	t.Run("lostReplyAcrossRestarts", s.testLostReply)
	t.Run("expiresDuringPreparation", s.testExpiresDuringPreparation)
	t.Run("renderFailureAndInvalidReply", s.testRenderFailureAndInvalidReply)
	t.Run("prepareCallbackErrors", s.testPrepareCallbackErrors)
	t.Run("remotePrepareAfterPoolWait", s.testRemotePrepareAfterPoolWait)
	t.Run("nonFiniteSendBy", s.testNonFiniteSendBy)
	t.Run("retryAfterSurvivesAttemptWriteFailure", s.testRetryAfterWriteFailure)
	t.Run("senderCancellation", s.testSenderCancellation)
}

func (s *dispatchSuite) testSupersededSnooze(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	id := s.createInvitation(t, uuid.New().String(), "recovered@example.test")
	s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "120"})
	hold := func() func() {
		t.Helper()
		returned, release := make(chan struct{}), make(chan struct{})
		sender := &singleSend{client: s.client, stop: func() {
			close(returned)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}}
		done, result, stop := startBackground(t, ctx, func(run context.Context) error {
			return s.mailWorker.Run(run, s.pool, sender, 1, s.client.Timeout())
		})
		select {
		case <-returned:
		case <-done:
			t.Fatalf("mail worker exited before sending: %v", result())
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return func() { close(release); check(t, stop()) }
	}
	first := hold()
	s.exec(t, "UPDATE app.river_job SET state='available' WHERE args->>'delivery_id'=$1", id)
	second := hold()
	first()
	s.assertSQL(t, "SELECT state='running' AND attempt=2 FROM app.river_job WHERE args->>'delivery_id'=$1", id)
	second()
	s.assertSQL(t, `SELECT j.state='completed' AND j.attempt=2 AND d.status='sent'
		FROM app.river_job j JOIN app.mail_deliveries d ON d.river_job_id=j.id WHERE d.delivery_id=$1`, id)
}

func (s *dispatchSuite) testDefaultMailConcurrency(t *testing.T) {
	first := s.createInvitation(t, uuid.New().String(), "first@example.test")
	second := s.createInvitation(t, uuid.New().String(), "second@example.test")
	var started atomic.Int32
	bothReady := make(chan struct{})
	local := s.mailWorker
	local.PrepareTx = func(ctx context.Context, _ pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		if started.Add(1) == 2 {
			close(bothReady)
		}
		select {
		case <-bothReady:
		case <-ctx.Done():
			t.Errorf("delivery %s waited for the other worker until %v", d.ID, ctx.Err())
		}
		return mailworker.Cancel("revoked"), nil
	}
	done, errFn, stop := startBackground(t, t.Context(), func(ctx context.Context) error {
		return local.Run(ctx, s.pool, s.client, 0, time.Second)
	})
	awaitSQLOrDone(t, t.Context(), s.admin, done, errFn, 15*time.Second, 15*time.Millisecond,
		"SELECT count(*)=2 FROM app.mail_deliveries WHERE delivery_id IN ($1,$2) AND status='cancelled'", first, second)
	check(t, stop())
}

func (s *dispatchSuite) claimMail(t *testing.T, id string) *river.Job[mailenqueue.Args] {
	t.Helper()
	job := &river.Job[mailenqueue.Args]{JobRow: &rivertype.JobRow{State: rivertype.JobStateRunning}, Args: mailenqueue.Args{DeliveryID: id}}
	check(t, s.admin.QueryRow(t.Context(), `UPDATE app.river_job SET state='running',
		attempt=attempt+1, attempted_at=clock_timestamp()
		WHERE args->>'delivery_id'=$1 RETURNING id, kind, queue, attempt, attempted_at, args`, id).
		Scan(&job.ID, &job.Kind, &job.Queue, &job.Attempt, &job.AttemptedAt, &job.EncodedArgs))
	return job
}

func (s *dispatchSuite) testSenderCancellation(t *testing.T) {
	id := s.createInvitation(t, uuid.New().String(), "cancel@example.test")
	job := s.claimMail(t, id)
	sender := heldSend{started: make(chan struct{}, 1), release: make(chan struct{}), failure: context.Canceled}
	w := mailworker.Worker{Pool: s.pool, Sender: sender, Source: mailworker.TxSource(prepare.Prepare)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Work(ctx, job) }()
	select {
	case <-sender.started:
		cancel()
	case err := <-done:
		t.Fatalf("ended before sending: %v", err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cooperative stop: %v", err)
	}
	s.assertSQL(t, "SELECT attempt_count=0 AND last_error_code IS NULL FROM app.mail_deliveries WHERE delivery_id=$1", id)
	close(sender.release)
	if err := w.Work(t.Context(), job); !errors.Is(err, mail.ErrRetryable) {
		t.Fatalf("independent sender cancellation: %v", err)
	}
	s.assertSQL(t, "SELECT attempt_count=1 AND last_error_code='mail_retryable' FROM app.mail_deliveries WHERE delivery_id=$1", id)
}

func (s *dispatchSuite) testSupersededRefusal(t *testing.T) {
	id := s.createInvitation(t, uuid.New().String(), "recovered@example.test")
	start := func(failure error) (chan struct{}, func() error) {
		t.Helper()
		sender := heldSend{started: make(chan struct{}), release: make(chan struct{}), failure: failure}
		done, errFn, stop := startBackground(t, t.Context(), func(ctx context.Context) error {
			return s.mailWorker.Run(ctx, s.pool, sender, 1, 5*time.Second)
		})
		select {
		case <-sender.started:
		case <-done:
			t.Fatalf("worker stopped: %v", errFn())
		case <-time.After(10 * time.Second):
			t.Fatal("worker did not claim job")
		}
		return sender.release, stop
	}
	refuse, stopOld := start(mail.ErrPermanent)
	old := &river.Job[mailenqueue.Args]{JobRow: &rivertype.JobRow{State: rivertype.JobStateRunning}, Args: mailenqueue.Args{DeliveryID: id}}
	check(t, s.admin.QueryRow(t.Context(), `UPDATE app.river_job SET state='available', scheduled_at=now()
		WHERE state='running' AND args->>'delivery_id'=$1 RETURNING id, kind, queue, attempt, attempted_at, args`, id).
		Scan(&old.ID, &old.Kind, &old.Queue, &old.Attempt, &old.AttemptedAt, &old.EncodedArgs))
	accept, stopCurrent := start(nil)
	w := mailworker.Worker{Pool: s.pool, Sender: resettingSender{}, Source: mailworker.TxSource(prepare.Prepare)}
	if err := w.Work(t.Context(), old); !errors.Is(err, platform.ErrAttempt) || !w.NextRetry(old).IsZero() {
		t.Errorf("superseded deferral returned %v with retry %v", err, w.NextRetry(old))
	}
	w.Source = mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	})
	if err := w.Work(t.Context(), old); !errors.Is(err, platform.ErrAttempt) {
		t.Errorf("superseded retry returned %v", err)
	}
	close(refuse)
	check(t, stopOld())
	s.assertSQL(t, "SELECT state='running' AND attempt=2 FROM app.river_job WHERE id=$1", old.ID)
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=0 AND last_error_code IS NULL FROM app.mail_deliveries WHERE delivery_id=$1", id)
	close(accept)
	check(t, stopCurrent())
	s.assertSQL(t, `SELECT d.status='sent' AND d.provider_message_id=d.delivery_id::text AND d.attempt_count=1 AND j.state='completed' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
}

type resettingSender struct{}

func (resettingSender) Send(context.Context, mail.Message) (mail.Receipt, error) {
	return mail.Receipt{}, &mail.RateLimitError{Kind: mail.MonthlyQuota, QuotaResetAt: time.Now().Add(time.Second)}
}

func (s *dispatchSuite) testRetryAfterWriteFailure(t *testing.T) {
	ctx := t.Context()
	id := s.createInvitation(t, uuid.New().String(), "limited@example.test")
	job := s.claimMail(t, id)
	worker := mailworker.Worker{
		Pool: s.pool, Sender: s.client,
		Source: mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Ready("limited@example.test", mailtemplate.Rendered{Subject: "Welcome", Text: "Hello", HTML: "<p>Hello</p>"}), nil
		}),
	}
	var deadline time.Time
	check(t, s.admin.QueryRow(ctx, "UPDATE app.mail_deliveries SET send_by=now()+interval '10 minutes' WHERE delivery_id=$1 RETURNING send_by", id).Scan(&deadline))
	s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "60"})
	lock, err := s.admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	_, err = lock.Exec(ctx, "SELECT FROM app.mail_deliveries WHERE delivery_id=$1 FOR UPDATE", id)
	check(t, err)
	earliest := time.Now().Add(time.Minute)
	err = worker.Work(ctx, job)
	if _, cause := postgres.Classify(ctx, err); cause != pgerrcode.LockNotAvailable || worker.NextRetry(job).Before(earliest) || s.mailSrv.callsFor(id) != 1 {
		t.Fatalf("failed attempt write returned %v with next retry %v", err, worker.NextRetry(job))
	}
	s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "7200"})
	err = worker.Work(ctx, job)
	if _, cause := postgres.Classify(ctx, err); cause != pgerrcode.LockNotAvailable || worker.NextRetry(job).Sub(deadline).Abs() > time.Second {
		t.Fatalf("blocked throttle returned %v with next retry %v, want expiry at %v", err, worker.NextRetry(job), deadline)
	}
	s.mailSrv.queue(id, stubMailAction{status: 409, errorName: "concurrent_idempotent_requests"})
	err = worker.Work(ctx, job)
	if _, cause := postgres.Classify(ctx, err); cause != pgerrcode.LockNotAvailable || !worker.NextRetry(job).IsZero() || s.mailSrv.callsFor(id) != 3 {
		t.Fatalf("blocked in-progress write returned %v with next retry %v", err, worker.NextRetry(job))
	}
	s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "monthly_quota_exceeded", retryAfter: "7200"})
	err = worker.Work(ctx, job)
	if _, cause := postgres.Classify(ctx, err); cause != pgerrcode.LockNotAvailable || worker.NextRetry(job).Sub(deadline).Abs() > time.Second {
		t.Fatalf("blocked quota write returned %v with next retry %v, want expiry at %v", err, worker.NextRetry(job), deadline)
	}
	check(t, lock.Rollback(ctx))
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=0 FROM app.mail_deliveries WHERE delivery_id=$1", id)
	for _, seconds := range []int{1, 2, 4, 8, 16, 16} {
		s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "1"})
		err = worker.Work(ctx, job)
		if wait, ok := errors.AsType[*river.JobSnoozeError](err); !ok || wait.Duration != time.Duration(seconds)*time.Second {
			t.Fatalf("repeated short throttle returned %v, want %ds snooze", err, seconds)
		}
	}
	t.Run("resetBeforeExpiry", func(t *testing.T) {
		s.exec(t, "UPDATE app.mail_deliveries SET send_by=now()+interval '12 seconds' WHERE delivery_id=$1", id)
		w := worker
		w.Sender = resettingSender{}
		err := w.Work(t.Context(), job)
		if wait, ok := errors.AsType[*river.JobSnoozeError](err); !ok || wait.Duration <= 0 || wait.Duration > 7*time.Second {
			t.Fatalf("short quota window after repeated throttling returned %v", err)
		}
	})
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now()+interval '10 minutes' WHERE delivery_id=$1", id)
	t.Run("lostDeferralCommit", func(t *testing.T) {
		gate := s.cluster.Gate(t, "invitations_worker")
		cfg := openWorkerPool(t, "invitations", gate.Config).Config()
		cfg.ConnConfig.Tracer = &ownershipTracer{commitHook: gate.Hold}
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		check(t, err)
		defer pool.Close()
		defer gate.Drop()
		w := worker
		w.Pool = pool
		s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "daily_quota_exceeded", retryAfter: "7200"})
		done := make(chan error, 1)
		go func() { done <- w.Work(t.Context(), job) }()
		gate.Wait(t)
		gate.Drop()
		if err := <-done; !errors.Is(err, postgres.ErrCommitUnknown) {
			t.Fatalf("lost deferral commit returned %v", err)
		}
		s.assertSQL(t, "SELECT status='pending' AND last_error_code='mail_daily_quota_exceeded' FROM app.mail_deliveries WHERE delivery_id=$1", id)
	})
	s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "7200"})
	err = worker.Work(ctx, job)
	if wait, ok := errors.AsType[*river.JobSnoozeError](err); !ok || wait.Duration < 9*time.Minute || wait.Duration > 10*time.Minute {
		t.Fatalf("throttle beyond delivery deadline returned %v", err)
	}
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1", id)
	s.exec(t, "UPDATE app.river_job SET state='available' WHERE id=$1", job.ID)
	before := s.mailSrv.callsFor(id)
	s.runUntil(t, s.client, `SELECT status='cancelled' AND last_error_code='expired' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
	if s.mailSrv.callsFor(id) != before {
		t.Fatal("sent again after the delivery window closed")
	}
}

func (s *dispatchSuite) testSMTPDispatch(t *testing.T) {
	srv := smtptest.Start(t, smtptest.ImplicitTLS, "")
	cfg := smtpworker.Config{
		Postgres: s.cluster.Config("invitations_worker"),
		SMTP: smtp.Config{
			Host: "127.0.0.1", Port: srv.Port, ImplicitTLS: true,
			CAFile: srv.CAFile, From: "sender@example.test", RequestTimeoutMillis: 2000,
		},
	}
	cmd := smtpworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Command("invitations", "mail.yaml")
	run := func(ctx context.Context) error { return cmd.Run(ctx, cfg) }
	revoked := uuid.New().String()
	cancelled := s.createInvitation(t, revoked, "revoked-smtp@example.test")
	s.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revoked)
	s.awaitDispatch(t, run, `SELECT status='cancelled' AND last_error_code='revoked' AND attempt_count=0
		FROM app.mail_deliveries WHERE delivery_id=$1`, cancelled)
	if len(srv.Messages()) != 0 {
		t.Fatal("SMTP received a revoked invitation")
	}

	for _, tc := range []struct {
		name string
		want int
	}{
		{"success", 1},
		{"lostReplyAfterDATA", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(srv.Messages())
			if tc.want == 2 {
				srv.DropNextReply()
			}
			id := s.createInvitation(t, uuid.New().String(), "smtp@example.test")
			s.exec(t, "UPDATE app.mail_deliveries SET created_at=now()-interval '25 hours' WHERE delivery_id=$1", id)
			s.awaitDispatch(t, run, `SELECT EXISTS(
				SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
				WHERE d.delivery_id=$1 AND d.status='sent' AND j.state='completed')`, id)
			messages := srv.Messages()[before:]
			if len(messages) != tc.want {
				t.Fatalf("SMTP accepted %d messages, want %d", len(messages), tc.want)
			}
			wantID := id + "@example.test"
			for _, raw := range messages {
				msg, err := netmail.ReadMessage(strings.NewReader(raw))
				check(t, err)
				if msg.Header.Get("Message-ID") != "<"+wantID+">" {
					t.Fatal("SMTP Message-ID does not match the delivery and sender domain")
				}
			}
			s.assertSQL(t, `SELECT provider_name='smtp' AND provider_message_id=$2 AND attempt_count=$3 AND last_error_code IS NULL
				FROM app.mail_deliveries WHERE delivery_id=$1`, id, wantID, tc.want)
		})
	}

	t.Run("interruptedAfterDATA", func(t *testing.T) {
		sender, err := smtp.New(cfg.SMTP)
		check(t, err)
		id := s.createInvitation(t, uuid.New().String(), "interrupted@example.test")
		received := srv.HoldNextReply()
		w := &mailworker.Worker{Pool: s.pool, Sender: sender, Source: mailworker.TxSource(prepare.Prepare)}
		done, errFn, stop := startBackground(t, t.Context(), func(ctx context.Context) error {
			return mailworker.Run(ctx, w, 1, prepare.CheckSourceAccess, func(_ context.Context, r *platform.Registry, _ int) error {
				r.SetStopBudget(150*time.Millisecond, 3*time.Second)
				return nil
			})
		})
		select {
		case <-received:
		case <-done:
			t.Fatalf("worker stopped before DATA: %v", errFn())
		case <-time.After(10 * time.Second):
			t.Fatal("SMTP relay did not receive DATA")
		}
		check(t, stop())
		s.assertSQL(t, `SELECT d.status='pending' AND d.attempt_count=1 AND d.last_error_code='mail_retryable'
			AND j.attempt=1 AND cardinality(j.errors)=1
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, id)
		s.awaitDispatch(t, run, "SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1", id)
	})

	t.Run("acceptedBeforeExpiry", func(t *testing.T) {
		before := len(srv.Messages())
		id, replay := s.replayableInvitation(t)
		received := srv.HoldNextReply()
		done, errFn, stop := startBackground(t, t.Context(), run)
		select {
		case <-received:
		case <-done:
			t.Fatalf("worker stopped before acceptance: %v", errFn())
		case <-time.After(10 * time.Second):
			t.Fatal("SMTP relay did not accept DATA")
		}
		var deadline time.Time
		check(t, s.admin.QueryRow(t.Context(), `UPDATE app.mail_deliveries SET send_by=clock_timestamp()
			WHERE delivery_id=$1 AND status='pending' RETURNING send_by`, id).Scan(&deadline))
		awaitSQLOrDone(t, t.Context(), s.admin, done, errFn, 15*time.Second, 25*time.Millisecond,
			`SELECT EXISTS(SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
				WHERE d.delivery_id=$1 AND d.status='cancelled' AND d.last_error_code='expired' AND j.state='completed')`, id)
		check(t, stop())
		replay(deadline)
		s.assertSQL(t, `SELECT status='cancelled' AND provider_message_id IS NULL AND attempt_count=1
			FROM app.mail_deliveries WHERE delivery_id=$1`, id)
		if len(srv.Messages()) != before+1 {
			t.Fatal("expected one SMTP acceptance despite local cancellation")
		}
	})
}

func (s *dispatchSuite) testConcurrentSubmission(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	logs := captureLogs(t)
	id := s.createInvitation(t, uuid.New().String(), "concurrent@example.test")
	s.exec(t, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", id)
	s.mailSrv.queue(id, stubMailAction{status: 409, errorName: "concurrent_idempotent_requests"})
	s.runUntil(t, s.client, `SELECT state='scheduled' OR finalized_at IS NOT NULL
		FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
	counts := collectJobAttempts(t, reader)
	want := jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "snoozed", exhausted: "false"}
	if len(counts) != 1 || counts[want] != 1 || !strings.Contains(logs.String(), `"reason":"job_snoozed"`) ||
		!strings.Contains(logs.String(), `"outcome":"snoozed"`) || !strings.Contains(logs.String(), `"exhausted":false`) {
		t.Fatalf("concurrent submission attempts: %v, logs: %s", counts, logs.String())
	}
	s.assertSQL(t, `SELECT d.status='pending' AND d.attempt_count=1 AND d.last_error_code='mail_in_progress'
		AND d.provider_message_id IS NULL AND j.state='scheduled' AND j.attempt=0 AND coalesce(cardinality(j.errors),0)=0
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)

	s.exec(t, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", id)
	s.runUntil(t, s.client, `SELECT d.status='sent' AND d.attempt_count=2 AND j.state='completed' AND j.attempt=1
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
	receipt, accepted := s.mailSrv.byKey(id)
	if !accepted || s.mailSrv.callsFor(id) != 2 {
		t.Fatal("expected the same delivery key on both requests")
	}
	s.assertSQL(t, "SELECT provider_message_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1", id, receipt.ID)
}

func (s *dispatchSuite) testConcurrentSubmissionExpires(t *testing.T) {
	id := s.createInvitation(t, uuid.New().String(), "expired-concurrent@example.test")
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '15 seconds' WHERE delivery_id=$1", id)
	s.mailSrv.queue(id, stubMailAction{status: 409, errorName: "concurrent_idempotent_requests"})
	s.runUntil(t, s.client, `SELECT state='scheduled' FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
	s.assertSQL(t, `SELECT j.scheduled_at BETWEEN d.send_by - interval '1 second' AND d.send_by + interval '1 second'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=clock_timestamp() WHERE delivery_id=$1", id)
	s.exec(t, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", id)
	s.runUntil(t, s.client, `SELECT d.status='cancelled' AND d.last_error_code='expired' AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
	if s.mailSrv.callsFor(id) != 1 {
		t.Fatal("expired delivery contacted the provider again")
	}
}

type singleSend struct {
	client *resend.Client
	stop   context.CancelFunc
	err    error
}

func (s *singleSend) Send(ctx context.Context, msg mail.Message) (mail.Receipt, error) {
	receipt, err := s.client.Send(ctx, msg)
	s.err = err
	s.stop()
	return receipt, err
}

func (s *dispatchSuite) runOnce(t *testing.T, cfg resend.Config) error {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	sender := &singleSend{client: newResendClient(t, cfg), stop: stop}
	check(t, s.mailWorker.Run(ctx, s.pool, sender, 1, sender.client.Timeout()))
	return sender.err
}

func (s *dispatchSuite) testLostReply(t *testing.T) {
	for _, tc := range []struct {
		name, replyTo, outcome string
	}{
		{"samePayload", "", "success"},
		{"changedPayloadAfterLostReply", "changed@example.test", "cancelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			spans := oteltest.RecordSpans(t)
			reader := oteltest.RecordMetrics(t)
			srv := startResendStub(t)
			cfg := srv.config("Invitations <sender-canary@example.test>")
			inv := uuid.New().String()
			id := s.createInvitation(t, inv, "recipient-canary@example.test")
			srv.queue(id, stubMailAction{dropAfterAccept: true})
			firstErr := s.runOnce(t, cfg)
			original, ok := srv.byKey(id)
			if !errors.Is(firstErr, mail.ErrRetryable) || !ok || srv.callsTotal() != 1 ||
				original.Headers["X-Entity-Ref-ID"] != id || !strings.Contains(original.Text, inv) ||
				len(original.To) != 1 || original.To[0] != "recipient-canary@example.test" ||
				!strings.Contains(original.request, "sender-canary") {
				t.Fatal("expected one accepted invitation and a retryable error after losing the reply")
			}
			s.assertSQL(t, `SELECT d.status='pending' AND d.attempt_count=1 AND d.provider_message_id IS NULL
				AND d.last_error_code='mail_retryable' AND d.send_by > now()
				AND j.state IN ('available','retryable') AND j.scheduled_at < d.send_by
				AND j.attempt=1 AND j.errors[1]->>'error'='mail_retryable'
				FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)

			cfg.ReplyTo = tc.replyTo
			secondErr := s.runOnce(t, cfg)
			requests := srv.retryRequests(t, id, original.ID)
			if tc.replyTo == "" {
				check(t, secondErr)
				if requests[0] != requests[1] {
					t.Fatal("retry changed the request body")
				}
				s.assertSQL(t, `SELECT d.status='sent' AND d.provider_name='resend' AND d.provider_message_id=$2
					AND d.last_error_code IS NULL AND d.attempt_count=2 AND j.state='completed' AND j.attempt=2
					FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id, original.ID)
			} else {
				if requests[0] == requests[1] || !strings.Contains(requests[1], tc.replyTo) || !errors.Is(secondErr, mail.ErrPermanent) {
					t.Fatal("expected a permanent conflict for changed content")
				}
				s.assertSQL(t, `SELECT d.status='failed' AND d.provider_message_id IS NULL AND d.attempt_count=2
					AND d.last_error_code='mail_permanent' AND j.state='cancelled' AND j.attempt=2
					AND j.errors[2]->>'error'='JobCancelError: mail_permanent'
					FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id WHERE d.delivery_id=$1`, id)
			}

			var riverErrors string
			check(t, s.admin.QueryRow(t.Context(), `SELECT to_json(errors)::text FROM app.river_job
				WHERE args->>'delivery_id'=$1`, id).Scan(&riverErrors))
			var observed strings.Builder
			fmt.Fprintf(&observed, "%+v %#v %+v %#v %s %s", firstErr, firstErr, secondErr, secondErr, logs.String(), riverErrors)
			var traced bool
			for _, sp := range spans.Ended() {
				fmt.Fprint(&observed, sp.Name(), sp.Attributes(), sp.Status(), sp.Events(), sp.Links())
				if sp.Name() == "river.attempt" && sp.Status().Description == "mail_retryable" {
					traced = true
				}
			}
			if !traced || !strings.Contains(logs.String(), `"reason":"mail_retryable"`) {
				t.Fatal("missing retry reason in River attempt logs or spans")
			}
			for _, private := range []string{
				srv.apiKey, srv.srv.URL, cfg.APIKeyFile, cfg.CAFile, "-canary", "@example.test",
				id, inv, original.Subject, original.ID, "invalid_idempotent_request",
			} {
				if private == "" || strings.Contains(observed.String(), private) {
					t.Fatal("private mail data in sender errors, logs, spans or River errors")
				}
			}
			checkMailAttemptMetrics(t, reader, tc.outcome)
		})
	}
}

func (s *dispatchSuite) testChangedPayloadAfterLostReply(t *testing.T) {
	id, replay := s.replayableInvitation(t)
	var deadline time.Time
	check(t, s.admin.QueryRow(t.Context(), "SELECT send_by FROM app.mail_deliveries WHERE delivery_id=$1", id).Scan(&deadline))
	calls := s.mailSrv.callsTotal()
	s.mailSrv.queue(id, stubMailAction{dropAfterAccept: true})
	drift := *s
	var prepared atomic.Int32
	drift.mailWorker.PrepareTx = func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		p, err := prepare.Prepare(ctx, tx, d)
		if d.ID == id && prepared.Add(1) > 1 {
			p = p.WithReplyTo("changed@example.test")
		}
		return p, err
	}
	drift.runUntil(t, s.client, `SELECT status <> 'pending' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
	replay(deadline)
	if _, ok := s.mailSrv.byKey(id); !ok || s.mailSrv.callsFor(id) != 2 || s.mailSrv.callsTotal() != calls+2 {
		t.Fatal("expected acceptance followed by one retry with the original key")
	}
	s.assertSQL(t, `SELECT status='failed' AND provider_message_id IS NULL AND attempt_count=2
		AND last_error_code='mail_permanent' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
}

func (s *dispatchSuite) testExpiresDuringPreparation(t *testing.T) {
	id := s.createInvitation(t, uuid.New().String(), "expires@example.test")
	var prepared atomic.Bool
	slow := *s
	slow.mailWorker.PrepareTx = func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		p, err := prepare.Prepare(ctx, tx, d)
		if err != nil {
			return p, err
		}
		var now, deadline time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp(), send_by FROM app.mail_deliveries WHERE delivery_id=$1", d.ID).Scan(&now, &deadline); err != nil {
			return p, err
		}
		select {
		case <-ctx.Done():
			return p, ctx.Err()
		case <-time.After(deadline.Sub(now)):
			prepared.Store(true)
			return p, nil
		}
	}
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '1 second' WHERE delivery_id=$1", id)
	slow.runUntil(t, slow.client, "SELECT status <> 'pending' FROM app.mail_deliveries WHERE delivery_id=$1", id)
	if !prepared.Load() || s.mailSrv.callsFor(id) != 0 {
		t.Fatalf("prepared=%t, provider calls=%d, want prepared with no send", prepared.Load(), s.mailSrv.callsFor(id))
	}
	s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='expired' AND attempt_count=0
		FROM app.mail_deliveries WHERE delivery_id=$1`, id)
}

func (s *dispatchSuite) testRemotePrepareAfterPoolWait(t *testing.T) {
	ctx := t.Context()
	id := s.createInvitation(t, uuid.New().String(), "waiting@example.test")
	job := s.claimMail(t, id)
	cfg := s.pool.Config()
	cfg.MaxConns = 1
	var delayed atomic.Bool
	cfg.PrepareConn = func(ctx context.Context, _ *pgx.Conn) (bool, error) {
		if delayed.Swap(true) {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(time.Second):
		}
		_, err := s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '500 milliseconds' WHERE delivery_id=$1", id)
		return true, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer pool.Close()
	w := mailworker.Worker{
		Pool:   pool,
		Sender: s.client,
		Source: mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			if pool.Stat().AcquiredConns() != 0 {
				t.Fatal("remote preparation holds a database connection")
			}
			return mailworker.Retry(mailworker.ErrRecipientMissing), nil
		}),
	}
	err = w.Work(ctx, job)
	if !errors.Is(err, mailworker.ErrRecipientMissing) {
		t.Fatalf("eligible delivery after checkout returned %v, want preparation retry", err)
	}
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=1 FROM app.mail_deliveries WHERE delivery_id=$1", id)
}

func (s *dispatchSuite) testNonFiniteSendBy(t *testing.T) {
	ctx := t.Context()
	id := s.createInvitation(t, uuid.New().String(), "deadline@example.test")
	job := s.claimMail(t, id)
	prepared := false
	w := mailworker.Worker{
		Pool:   s.pool,
		Sender: s.client,
		Source: mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			prepared = true
			return mailworker.Retry(mailworker.ErrRecipientMissing), nil
		}),
	}

	s.exec(t, "UPDATE app.mail_deliveries SET send_by='infinity' WHERE delivery_id=$1", id)
	err := w.Work(ctx, job)
	if scan, ok := errors.AsType[pgx.ScanArgError](err); !ok || scan.FieldName != "send_by" || prepared {
		t.Fatalf("infinite deadline: prepared=%v err=%v, want send_by scan failure before preparation", prepared, err)
	}
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=0 FROM app.mail_deliveries WHERE delivery_id=$1", id)

	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now()+interval '1 hour' WHERE delivery_id=$1", id)
	if err := w.Work(ctx, job); !errors.Is(err, mailworker.ErrRecipientMissing) || !prepared {
		t.Fatalf("finite deadline: prepared=%v err=%v, want preparation retry", prepared, err)
	}
}

func (s *dispatchSuite) testPrepareCallbackErrors(t *testing.T) {
	ctx := t.Context()
	deliveryID := s.createInvitation(t, uuid.New().String(), "prepare-error@example.test")
	job := s.claimMail(t, deliveryID)
	sourceErr := errors.New("source callback failed")

	local := &mailworker.Worker{
		Pool:   s.pool,
		Sender: s.client,
		Source: mailworker.TxSource(func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
			_, err := tx.Exec(ctx, "UPDATE app.mail_deliveries SET last_error_code='mail_retryable' WHERE delivery_id=$1", d.ID)
			if err != nil {
				return mailworker.Prepared{}, err
			}
			return mailworker.Retry(mailworker.ErrRecipientMissing), sourceErr
		}),
	}
	if err := local.Work(ctx, job); !errors.Is(err, sourceErr) {
		t.Fatalf("local Work error = %v, want %v", err, sourceErr)
	}
	s.assertSQL(t, `SELECT status='pending' AND attempt_count=0 AND last_error_code IS NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, deliveryID)

	local.Source = mailworker.TxSource(func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Prepared{}, nil
	})
	job.Args.RetryAt = time.Now().Add(time.Hour)
	if err := local.Work(ctx, job); err == nil || !local.NextRetry(job).IsZero() {
		t.Fatalf("empty preparation returned %v with retry at %v", err, local.NextRetry(job))
	}
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=0 FROM app.mail_deliveries WHERE delivery_id=$1", deliveryID)

	remote := &mailworker.Worker{
		Pool:   s.pool,
		Sender: s.client,
		Source: mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Retry(mailworker.ErrRecipientMissing), sourceErr
		}),
	}
	if err := remote.Work(ctx, job); !errors.Is(err, mailworker.ErrSourceUnavailable) {
		t.Fatalf("remote Work error = %v, want %v", err, mailworker.ErrSourceUnavailable)
	}
	if !remote.NextRetry(job).IsZero() {
		t.Fatal("source failure without a provider delay should use River's retry policy")
	}
	s.assertSQL(t, `SELECT status='pending' AND attempt_count=1 AND last_error_code='mail_source_unavailable'
		AND river_job_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1`, deliveryID, job.ID)
	if s.mailSrv.callsFor(deliveryID) != 0 {
		t.Fatal("prepare error contacted provider")
	}
}

func (s *dispatchSuite) testSchemaAndAccessGuards(t *testing.T) {
	ctx := t.Context()
	jobsVerify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	expect(t, s.admin, string(jobsVerify))

	s.exec(t, "ALTER TABLE app.mail_deliveries RENAME COLUMN created_at TO created_on")
	if err := mailworker.CheckAccess(ctx, s.pool); err == nil {
		t.Fatal("worker accepted a missing delivery read column")
	}
	s.exec(t, "ALTER TABLE app.mail_deliveries RENAME COLUMN created_on TO created_at")
	check(t, mailworker.CheckAccess(ctx, s.pool))

	s.exec(t, "ALTER TABLE app.river_job DISABLE TRIGGER job_attempt_guard")
	if err := s.mailWorker.Run(ctx, s.pool, s.client, 1, time.Second); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("disabled job attempt guard: %v", err)
	}
	s.exec(t, "ALTER TABLE app.river_job ENABLE TRIGGER job_attempt_guard")

	const rollbackID = "3e5cd30f-cea4-4c33-9bbc-247cd68a0533"
	s.exec(t, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM invitations_app")
	defer s.execCleanup(t, "GRANT INSERT (send_by) ON app.mail_deliveries TO invitations_app")
	tx, err := s.app.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, tx)
	}()
	_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
		VALUES ($1, gen_random_uuid(), gen_random_uuid(), 'rollback@example.test')`, rollbackID)
	check(t, err)
	if err := s.enqueue(ctx, tx, notice.Initial(rollbackID)); err == nil {
		t.Fatal("expected enqueue failure without send_by INSERT privilege")
	}
	check(t, tx.Rollback(ctx))
	s.assertSQL(t, "SELECT NOT EXISTS(SELECT FROM app.invitations WHERE id=$1) AND NOT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1) AND NOT EXISTS(TABLE app.river_job)", rollbackID)
	s.exec(t, "GRANT INSERT (send_by) ON app.mail_deliveries TO invitations_app")

	s.exec(t, "REVOKE UPDATE (provider_message_id) ON app.mail_deliveries FROM invitations_worker")
	defer s.execCleanup(t, "GRANT UPDATE (provider_message_id) ON app.mail_deliveries TO invitations_worker")
	if err := s.mailWorker.Run(ctx, s.pool, s.client, 1, time.Second); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("missing delivery update grant: %v", err)
	}
	s.exec(t, "GRANT UPDATE (provider_message_id) ON app.mail_deliveries TO invitations_worker")

	s.exec(t, "REVOKE SELECT ON app.invitation_mail_source FROM invitations_worker")
	defer s.execCleanup(t, "GRANT SELECT ON app.invitation_mail_source TO invitations_worker")
	if err := s.mailWorker.Run(ctx, s.pool, s.client, 1, time.Second); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("missing mail source grant: %v", err)
	}
	s.exec(t, "GRANT SELECT ON app.invitation_mail_source TO invitations_worker")
}

func (s *dispatchSuite) testRetryAfterLostReply(t *testing.T) {
	invitation := uuid.New().String()
	delivery := s.createInvitation(t, invitation, "lost@example.test")
	var job int64
	check(t, s.admin.QueryRow(t.Context(), `SELECT id FROM app.river_job
		WHERE args->>'delivery_id'=$1 AND state='available' AND attempt=0`, delivery).Scan(&job))
	before := s.mailSrv.callsTotal()
	s.mailSrv.queue(delivery, stubMailAction{dropAfterAccept: true})
	s.runUntil(t, s.client, `SELECT EXISTS (
		SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1 AND d.status='sent' AND j.state='completed')`, delivery)
	accepted, ok := s.mailSrv.byKey(delivery)
	if !ok || s.mailSrv.callsFor(delivery) != 2 || s.mailSrv.callsTotal() != before+2 {
		t.Fatal("expected exactly two POSTs with the original delivery key")
	}
	s.assertSQL(t, `SELECT count(*)=1 AND bool_and(d.delivery_id=$2 AND d.status='sent' AND d.attempt_count=2
			AND d.provider_name='resend' AND d.provider_message_id=$3 AND d.last_error_code IS NULL
			AND d.river_job_id=$4 AND j.id=$4 AND j.state='completed' AND j.attempt=2)
		FROM app.mail_deliveries d LEFT JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.source_id=$1`, invitation, delivery, accepted.ID, job)
}

func (s *dispatchSuite) testCoreDispatchOutcomesAndRetries(t *testing.T) {
	ctx := t.Context()
	const (
		opRef       = "0123456789abcdef"
		active      = "044bd3a3-4f66-4776-868f-258e951ef287"
		revoked     = "f8106eae-a464-4341-b453-6148ab417382"
		expired     = "6a73beed-d798-47d1-8105-42ed3eeae3fc"
		rejected422 = "ae5cd30f-cea4-4c33-9bbc-247cd68a0525"
		retry429    = "be5cd30f-cea4-4c33-9bbc-247cd68a0526"
		exhaustedID = "ee5cd30f-cea4-4c33-9bbc-247cd68a0529"
	)

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01"
	traced := trace.ContextWithSpanContext(ctx, correlation.ParseTraceparent(parent))
	activeDelivery := createInvitationWithMail(t, correlation.WithOperationRef(traced, opRef), s.app, s.admin, s.enqueue, active, "active@example.test")
	s.assertSQL(t, `SELECT metadata->>'op_ref'=$1 AND metadata->>'traceparent'=$2 FROM app.river_job WHERE args->>'delivery_id'=$3`, opRef, parent, activeDelivery)
	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	txDup, err := s.app.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, txDup)
	}()
	created, err := mailenqueue.RecordTx(ctx, txDup, inserter, intent.DeliverySpec(notice.Initial(active), time.Now().UTC()))
	check(t, err)
	if created {
		t.Fatal("duplicate delivery key created another invitation email")
	}
	check(t, txDup.Commit(ctx))
	s.assertSQL(t, `SELECT count(*)=1 AND bool_and(delivery_key='invitation:'||source_id::text
		AND source_kind='invitation' AND template_name='invitation' AND template_version=1)
		FROM app.mail_deliveries WHERE source_id=$1`, active)

	revokedDelivery := s.createInvitation(t, revoked, "revoked@example.test")
	expiredDelivery := s.createInvitation(t, expired, "expired@example.test")
	rejectedDelivery := s.createInvitation(t, rejected422, "bad-422@example.test")
	retryDelivery := s.createInvitation(t, retry429, "retry@example.test")
	exhaustedDelivery := s.createInvitation(t, exhaustedID, "exhausted@example.test")

	s.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revoked)
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now() - interval '1 second' WHERE delivery_id=$1", expiredDelivery)
	s.exec(t, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", exhaustedDelivery)

	s.mailSrv.queue(rejectedDelivery, stubMailAction{status: 422, errorName: "validation_error"})
	s.mailSrv.queue(retryDelivery, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "1"})
	s.mailSrv.queue(exhaustedDelivery, stubMailAction{status: 500, errorName: "application_error"})

	s.runUntil(t, s.client, `SELECT (SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='cancelled' AND last_error_code='revoked' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='cancelled' AND last_error_code='expired' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND (SELECT status='failed' AND last_error_code='mail_permanent' FROM app.mail_deliveries WHERE delivery_id=$4)
		AND (SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$5)
		AND (SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$6)`,
		activeDelivery, revokedDelivery, expiredDelivery, rejectedDelivery, retryDelivery, exhaustedDelivery)

	storedActive, ok := s.mailSrv.byKey(activeDelivery)
	if !ok || len(storedActive.To) != 1 || storedActive.To[0] != "active@example.test" ||
		storedActive.Headers["X-Entity-Ref-ID"] != activeDelivery ||
		!strings.Contains(storedActive.Text, active) || !strings.Contains(storedActive.HTML, active) {
		t.Fatalf("unexpected active stored email: %+v", storedActive)
	}
	if s.mailSrv.callsFor(revokedDelivery) != 0 || s.mailSrv.callsFor(expiredDelivery) != 0 {
		t.Fatal("revoked or expired delivery contacted provider")
	}

	if s.mailSrv.callsFor(activeDelivery) != 1 {
		t.Fatal("expected one POST for the normal delivery")
	}

	if !strings.Contains(s.logs.String(), `"op_ref":"`+opRef+`"`) || !strings.Contains(s.logs.String(), `"job_id":`) {
		t.Fatalf("missing correlated op_ref or job_id in river attempt logs: %s", s.logs.String())
	}

	var replayJobID int64
	check(t, s.admin.QueryRow(ctx, `INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,'mail',jsonb_build_object('delivery_id',$2::text),1) RETURNING id`, mailenqueue.Kind, revokedDelivery).Scan(&replayJobID))
	s.runUntil(t, s.client, `SELECT state='completed' FROM app.river_job WHERE id=$1`, replayJobID)
	if s.mailSrv.callsFor(revokedDelivery) != 0 {
		t.Fatal("replayed cancelled job contacted provider")
	}
	s.assertSQL(t, `SELECT NOT EXISTS (
		SELECT FROM app.river_job, unnest(errors) AS e
		WHERE e::text LIKE '%@example.test%' OR e::text LIKE '%`+s.mailSrv.apiKey+`%'
	)`)
}

func (s *dispatchSuite) testRenderFailureAndInvalidReply(t *testing.T) {
	const (
		renderFailID = "7e5cd30f-cea4-4c33-9bbc-247cd68a0537"
		invalid200ID = "6e5cd30f-cea4-4c33-9bbc-247cd68a0536"
	)
	renderDelivery := s.createInvitation(t, renderFailID, "render@example.test")
	inv200Delivery := s.createInvitation(t, invalid200ID, "inv200@example.test")

	s.exec(t, "UPDATE app.mail_deliveries SET template_version=99 WHERE delivery_id=$1", renderDelivery)
	s.mailSrv.queue(inv200Delivery, stubMailAction{invalidJSON200: true})

	s.runUntil(t, s.client, `SELECT (SELECT status='failed' AND last_error_code='mail_render_failed' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='pending' AND attempt_count=1 AND last_error_code='mail_retryable' FROM app.mail_deliveries WHERE delivery_id=$2)`,
		renderDelivery, inv200Delivery)

	if s.mailSrv.callsFor(renderDelivery) != 0 {
		t.Fatal("render failure contacted provider")
	}
	s.assertSQL(t, `SELECT state='cancelled' AND attempt=1 AND errors[1]->>'error'='JobCancelError: mail_render_failed'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, renderDelivery)

	s.exec(t, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1`, inv200Delivery)
	s.runUntil(t, s.client, `SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, inv200Delivery)
}
