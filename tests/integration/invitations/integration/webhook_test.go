//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/invitations/jobs/prepare"
	"example.com/backend/tests/integration/invitations/jobs/webhooks/receiver"
)

const (
	webhookPath = "/webhooks/resend"
	signingKey  = "fixture endpoint secret"
)

var trackedMail = resenddelivery.Local{CheckAccess: prepare.CheckSourceAccess, PrepareTx: prepare.Prepare}

type webhookFlow struct {
	*dispatchSuite
	site *invitationSite
	url  string
	http *http.Client
	api  *probe.Process
	cfg  receiver.Config
}

func newWebhookFlowOn(t *testing.T, cluster *pgtest.Cluster) *webhookFlow {
	t.Helper()
	s := newDispatchSuiteOn(t, cluster)
	s.assertSQL(t, "SELECT to_regclass('app.webhook_events') IS NULL")
	if out, err := s.cluster.Migration(t, "../jobs/webhooks", "invitations").CombinedOutput(); err != nil {
		t.Fatalf("migrate: %v %s", err, out)
	}
	site := seedSite(t, openDB(t, s.cluster))
	dir := t.TempDir()
	check(t, mtls.Write(dir))
	check(t, os.WriteFile(dir+"/issuer.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: site.issuer.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(dir+"/signing", []byte("whsec_"+base64.StdEncoding.EncodeToString([]byte(signingKey))), 0o600))
	check(t, os.WriteFile(dir+"/recipient", []byte(strings.Repeat("x", 32)), 0o600))
	cfg := receiver.Config{
		ListenOn: freeAddress(t), TimeoutMillis: 2500, MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		Postgres: s.cluster.Config("invitations_app"), TeamID: site.team,
		Source:             resendhook.Source{SourceID: "resend:test:account:invitations", RecipientKeyFiles: map[string]string{"v1": dir + "/recipient"}},
		SigningSecretFiles: []string{dir + "/signing"},
	}
	cfg.TLS.CertFile, cfg.TLS.KeyFile = dir+"/server.pem", dir+"/server.key"
	cfg.Identity.ClientID, cfg.Identity.Audience = "team-web", "team-api"
	cfg.Identity.Issuer, cfg.Identity.CAFile = site.issuer.Issuer, dir+"/issuer.pem"

	raw, err := yaml.Marshal(cfg)
	check(t, err)
	check(t, os.WriteFile(dir+"/api.yaml", raw, 0o600))
	api := probe.StartProcess(t, probe.ProcessConfig{}, buildBinary(t, "receiver", "../jobs/webhooks/cmd/api"),
		"-f", dir+"/api.yaml")
	roots, err := tlsroots.LoadFile(dir + "/ca.pem")
	check(t, err)
	client := &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}}
	t.Cleanup(client.CloseIdleConnections)
	f := &webhookFlow{dispatchSuite: s, site: site, url: "https://" + cfg.ListenOn, http: client, api: api, cfg: cfg}
	awaitCondOrDone(t, t.Context(), "mixed API readiness", api.Done(), api.Wait, func() bool {
		return probe.SendWith(client, f.request(t, "GET", "/readyz", ""), 4096).Status == 200
	})
	return f
}

func (f *webhookFlow) request(t *testing.T, method, path, body string) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), method, f.url+path, strings.NewReader(body))
	check(t, err)
	return r
}

func (f *webhookFlow) send(t *testing.T, r *http.Request, status int, code string) reply {
	t.Helper()
	res, err := f.http.Do(r)
	check(t, err)
	return checkResponse(t, res, status, code)
}

func (f *webhookFlow) signedEvent(t *testing.T, event, body string) *http.Request {
	t.Helper()
	r := f.request(t, "POST", webhookPath, body)
	r.Header = svixtest.Headers([]byte(signingKey), event, time.Now(), []byte(body))
	r.Header.Set("Content-Type", "application/json")
	return r
}

func (f *webhookFlow) delivered(t *testing.T, event, id, emailID, to string) {
	t.Helper()
	body := fmt.Sprintf(`{"type":"email.delivered","created_at":"2026-03-04T18:35:12.123Z","data":{"email_id":%q,"to":[%q],"subject":"delivery subject canary","tags":{"delivery_id":%q}}}`, emailID, to, id)
	f.send(t, f.signedEvent(t, event, body), 200, "")
}

func sentBody(id, emailID string) string {
	return fmt.Sprintf(`{"type":"email.sent","created_at":"2026-03-04T18:35:10Z","data":{"email_id":%q,"to":[%q],"tags":{"delivery_id":%q}}}`, emailID, trackedRecipient, id)
}

func (f *webhookFlow) sent(t *testing.T, event, id, emailID string) {
	t.Helper()
	f.send(t, f.signedEvent(t, event, sentBody(id, emailID)), 200, "")
}

func (f *webhookFlow) testSentAfterLostReply(t *testing.T) {
	cfg := f.trackedConfig(t)
	cmd := trackedMail.Command("invitations", "")
	run := func(ctx context.Context) error { return cmd.Run(ctx, cfg) }
	id := f.createInvitation(t, uuid.New().String(), trackedRecipient)
	f.exec(t, `UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1`, id)
	f.mailSrv.queue(id, stubMailAction{dropAfterAccept: true})
	f.awaitDispatch(t, run, `SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$1`, id)
	msg, ok := f.mailSrv.byKey(id)
	if !ok {
		t.Fatal("provider did not accept the message")
	}
	f.sent(t, "msg_sent", id, msg.ID)
	f.awaitDispatch(t, run, `SELECT state IN ('completed','blocked') FROM app.webhook_events WHERE provider_event_id='msg_sent'`)
	f.assertSQL(t, `SELECT status='sent' AND provider_message_id=$2 AND b.email_id=$2 AND attempt_count=1
		AND NOT EXISTS (SELECT FROM app.mail_delivered WHERE delivery_id=$1)
		FROM app.mail_deliveries JOIN app.resend_bindings b USING(delivery_id) WHERE delivery_id=$1`, id, msg.ID)
	f.sent(t, "msg_sent", id, msg.ID)
	f.sent(t, "msg_sent_again", id, msg.ID)
	f.awaitDispatch(t, run, `SELECT state IN ('completed','blocked') FROM app.webhook_events WHERE provider_event_id='msg_sent_again'`)
	f.assertSQL(t, `SELECT outcome='already_applied' AND reference=$1::uuid::text
		AND NOT EXISTS (SELECT FROM app.mail_delivered WHERE delivery_id=$1)
		FROM app.webhook_events WHERE provider_event_id='msg_sent_again'`, id)
	f.delivered(t, "msg_delivered", id, msg.ID, trackedRecipient)
	f.awaitDispatch(t, run, `SELECT count(*)=3 FROM app.webhook_events
		WHERE provider_event_id IN ('msg_sent','msg_sent_again','msg_delivered') AND state='completed'`)
	f.assertSQL(t, `SELECT delivered_at='2026-03-04T18:35:12.123Z' FROM app.mail_delivered WHERE delivery_id=$1`, id)
	if f.mailSrv.callsFor(id) != 1 {
		t.Fatal("webhook contacted the provider")
	}
}

func (f *webhookFlow) testRedrive(t *testing.T) {
	recipients, err := f.cfg.Source.Open()
	check(t, err)
	tracker := resenddelivery.Tracker{Recipients: recipients}
	cfg := f.trackedConfig(t)
	id := f.createInvitation(t, uuid.NewV7().String(), trackedRecipient)
	f.awaitDispatch(t, func(ctx context.Context) error {
		return trackedMail.Run(ctx, f.pool, cfg)
	}, "SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1", id)
	msg, ok := f.mailSrv.byKey(id)
	if !ok {
		t.Fatal("missing send")
	}
	op := f.cluster.WebhookOperator(t, f.admin, recipients.SourceID())
	f.delivered(t, "msg_match", id, msg.ID, trackedRecipient)
	f.exec(t, `UPDATE app.river_job SET max_attempts=1 WHERE id=(SELECT river_job_id FROM app.webhook_events WHERE provider_event_id='msg_match');
 CREATE FUNCTION app.refuse_fact() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'fact unavailable'; END $$;
 CREATE TRIGGER refuse_fact BEFORE INSERT ON app.mail_delivered
 FOR EACH ROW EXECUTE FUNCTION app.refuse_fact()`)
	cfg.MaxWorkers = 1
	done, errFn, stop := startBackground(t, t.Context(), func(ctx context.Context) error { return trackedMail.Run(ctx, f.pool, cfg) })
	awaitSQLOrDone(t, t.Context(), f.admin, done, errFn, 15*time.Second, 20*time.Millisecond, `SELECT EXISTS(
 SELECT FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
 WHERE e.provider_event_id='msg_match' AND e.state='pending' AND j.state='discarded' AND j.attempt=j.max_attempts)`)
	check(t, stop())
	f.exec(t, `DROP TRIGGER refuse_fact ON app.mail_delivered; DROP FUNCTION app.refuse_fact();
 DELETE FROM app.river_job WHERE id=(SELECT river_job_id FROM app.webhook_events WHERE provider_event_id='msg_match')`)
	applyNotice(t, f.dispatchSuite, tracker, signedDelivery(t, tracker, id, msg.ID, trackedRecipient), resenddelivery.Applied)
	f.delivered(t, "msg_mismatch", id, msg.ID, "another@example.test")
	f.delivered(t, "msg_unknown", uuid.NewV7().String(), "re_unknown", trackedRecipient)
	f.exec(t, `UPDATE app.river_job SET state='cancelled',finalized_at=now()
 WHERE id IN (SELECT river_job_id FROM app.webhook_events WHERE provider_event_id IN ('msg_mismatch','msg_unknown'))`)
	var elevated bool
	check(t, op.QueryRow(t.Context(), `SELECT has_any_column_privilege('app.resend_attempts','UPDATE')
        OR has_any_column_privilege('app.mail_deliveries','UPDATE')`).Scan(&elevated))
	if elevated {
		t.Fatal("operator can change delivery evidence")
	}
	for _, tc := range []struct{ event, want, result string }{
		{"msg_match", "replaced", "already_applied"},
		{"msg_mismatch", "retried", "recipient_conflict"},
		{"msg_unknown", "retried", "no_authorized_attempt"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			command := ingest.Review{OperationID: uuid.NewV7().String(), EvidenceID: uuid.NewV7().String(), Action: ingest.Retry}
			check(t, f.admin.QueryRow(t.Context(), "SELECT id FROM app.webhook_events WHERE provider_event_id=$1", tc.event).Scan(&command.ReceiptID))
			got, err := ingest.Redrive(t.Context(), op, recipients.SourceID(), command)
			check(t, err)
			if got.Decision != tc.want {
				t.Fatalf("got %v, expected %s", got, tc.want)
			}
			f.assertSQL(t, `SELECT state='pending' AND outcome IS NULL AND river_job_id=$2
                FROM app.webhook_events WHERE id=$1`, command.ReceiptID, got.RiverJobID)
			f.awaitDispatch(t, func(ctx context.Context) error {
				return trackedMail.Run(ctx, f.pool, cfg)
			}, `SELECT e.state <> 'pending' AND j.state='completed' AND coalesce(e.outcome,e.blocked_reason)=$2
                FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id WHERE e.id=$1`, command.ReceiptID, tc.result)
		})
	}
	f.assertSQL(t, `SELECT count(*)=1 AND bool_and(e.state='completed' AND e.outcome='already_applied' AND e.reference=$1
 AND e.river_job_id IS NOT NULL)
 AND (SELECT count(*) FROM app.mail_delivered WHERE delivery_id=$1::uuid)=1
 AND (SELECT count(*) FROM app.webhook_events WHERE provider_event_id IN ('msg_mismatch','msg_unknown') AND state='blocked')=2
 AND (SELECT hold_reason='recipient_conflict' FROM app.resend_attempts WHERE delivery_id=$1::uuid)
 FROM app.webhook_events e WHERE e.provider_event_id='msg_match'`, id)
	if f.mailSrv.callsFor(id) != 1 {
		t.Fatal("operator repeated Send")
	}
}

func (f *webhookFlow) trackedConfig(t *testing.T) resenddelivery.Config {
	t.Helper()
	return trackedWorkerConfig(t, f.dispatchSuite, f.cfg.Source)
}

func trackedWorkerConfig(t *testing.T, s *dispatchSuite, source resendhook.Source) resenddelivery.Config {
	t.Helper()
	return resenddelivery.Config{
		Source:   source,
		Postgres: s.cluster.Config("invitations_worker"),
		Mail:     s.mailSrv.config("Invitations <no-reply@example.test>"),
	}
}

func testResendWebhook(t *testing.T, cluster *pgtest.Cluster) {
	f := newWebhookFlowOn(t, cluster)
	t.Run("receipt_access", func(t *testing.T) {
		f.exec(t, "REVOKE INSERT (provider_event_id) ON app.webhook_events FROM invitations_app")
		f.send(t, f.request(t, "GET", "/readyz", ""), 503, "unavailable")
		f.exec(t, "GRANT INSERT (provider_event_id) ON app.webhook_events TO invitations_app")
		f.send(t, f.request(t, "GET", "/readyz", ""), 200, "")
	})
	t.Run("HTTP", f.testHTTP)
	dir := t.TempDir()
	cfg := f.trackedConfig(t)
	cfg.Mail.RequestTimeoutMillis = 6500
	bin := buildBinary(t, "worker", "../jobs/webhooks/cmd/worker")
	config := writeJSONFile(t, dir, "worker.yaml", cfg)
	start := func(t *testing.T) *probe.Process {
		t.Helper()
		return probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 10 * time.Second, Stdout: f.logs, Stderr: f.logs}, bin, "-f", config)
	}
	t.Run("early and duplicate", func(t *testing.T) { f.testEarly(t, start) })
	t.Run("sent after lost reply", f.testSentAfterLostReply)
	t.Run("lost reply and replacement", func(t *testing.T) { f.testLostReply(t, start) })
	t.Run("redrive", f.testRedrive)
	t.Run("write_budget", f.testWriteBudget)
}

func (f *webhookFlow) testWriteBudget(t *testing.T) {
	r := f.signedEvent(t, "msg_budget", sentBody(uuid.New().String(), "re_budget"))
	pgtest.CheckWebhookBudget(t, f.app, r, func(pool *pgxpool.Pool) http.Handler {
		var h http.Handler
		resources, err := proc.Assemble(func(scope *proc.Scope) error {
			build, err := receiver.Prepare(f.cfg, scope)
			if err != nil {
				return err
			}
			api, err := build(pool)
			if err != nil {
				return err
			}
			if len(api.SignedPOSTs) != 1 {
				return fmt.Errorf("expected one signed POST handler, got %d", len(api.SignedPOSTs))
			}
			_, h, err = api.SignedPOSTs[0](t.Context())
			return err
		})
		cleanupResources(t, resources.Close)
		check(t, err)
		return h
	})
}

func (f *webhookFlow) testEarly(t *testing.T, start func(*testing.T) *probe.Process) {
	id := f.createInvitation(t, uuid.New().String(), trackedRecipient)
	accepted, release := make(chan string, 1), make(chan string, 1)
	f.mailSrv.queue(id, stubMailAction{accepted: accepted, release: release})
	p := start(t)
	var message string
	select {
	case message = <-accepted:
	case <-p.Done():
		t.Fatal(p.Output())
	case <-time.After(10 * time.Second):
		t.Fatal("send did not reach provider")
	}
	f.delivered(t, "msg_early", id, message, trackedRecipient)
	f.await(t, p, `SELECT a.hold_reason IS NULL AND d.status='sent' AND j.state='running'
		AND e.state='completed' AND w.state='completed' AND w.attempt=1
		FROM app.mail_deliveries d JOIN app.resend_attempts a USING(delivery_id)
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		CROSS JOIN app.webhook_events e JOIN app.river_job w ON w.id=e.river_job_id
		WHERE d.delivery_id=$1 AND e.provider_event_id='msg_early'`, id)
	release <- ""
	f.await(t, p, `SELECT d.status='sent' AND d.provider_message_id=$2 AND j.state='completed'
		AND f.delivered_at='2026-03-04T18:35:12.123Z' AND e.outcome='applied'
		FROM app.mail_deliveries d JOIN app.mail_delivered f USING(delivery_id)
		JOIN app.webhook_events e ON e.reference=d.delivery_id::text JOIN app.river_job j ON e.river_job_id=j.id
		WHERE d.delivery_id=$1 AND e.provider_event_id='msg_early'`, id, message)
	f.delivered(t, "msg_early", id, message, trackedRecipient)
	f.delivered(t, "msg_second", id, message, trackedRecipient)
	f.await(t, p, `SELECT outcome='already_applied' AND reference=$1 FROM app.webhook_events WHERE provider_event_id='msg_second'`, id)
	f.delivered(t, "msg_early", id, "re_other", trackedRecipient)
	f.sent(t, "msg_late", id, message)
	f.await(t, p, `SELECT outcome='already_applied' AND reference=$1 FROM app.webhook_events WHERE provider_event_id='msg_late'`, id)
	f.assertSQL(t, `SELECT count(*)=1 AND (SELECT count(*) FROM app.mail_delivered WHERE delivery_id=$1)=1
		FROM app.webhook_events e JOIN app.webhook_conflicts c ON e.id=c.receipt_id
		WHERE e.provider_event_id='msg_early' AND e.state='completed' AND e.outcome='applied' AND e.reference=$1::uuid::text`, id)
	if f.mailSrv.callsFor(id) != 1 {
		t.Fatal("webhook repeated Send")
	}
	check(t, p.Stop())
}

func (f *webhookFlow) testLostReply(t *testing.T, start func(*testing.T) *probe.Process) {
	lost := f.createInvitation(t, uuid.New().String(), trackedRecipient)
	f.mailSrv.queue(lost, stubMailAction{dropAfterAccept: true}, stubMailAction{status: 422, errorName: "validation_error"})
	other := f.createInvitation(t, uuid.New().String(), "other-invite@example.test")
	p := start(t)
	f.await(t, p, `SELECT status='failed' AND provider_message_id IS NULL AND attempt_count=2
		FROM app.mail_deliveries WHERE delivery_id=$1`, lost)
	f.await(t, p, "SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1", other)
	check(t, p.Stop())
	accepted, ok := f.mailSrv.byKey(lost)
	if !ok {
		t.Fatal("missing acceptance after lost response")
	}
	second, ok := f.mailSrv.byKey(other)
	if !ok {
		t.Fatal("missing unrelated acceptance")
	}
	f.delivered(t, "msg_conflict", other, second.ID, second.To[0])
	f.delivered(t, "msg_conflict", other, "re_conflict", second.To[0])
	f.delivered(t, "msg_ambiguous", other, second.ID, trackedRecipient)
	f.delivered(t, "msg_recover", lost, accepted.ID, trackedRecipient)
	var old int64
	check(t, f.admin.QueryRow(t.Context(), `SELECT river_job_id FROM app.webhook_events WHERE provider_event_id='msg_recover'`).Scan(&old))
	f.exec(t, `WITH replacement AS (
		INSERT INTO app.river_job(args,kind,queue,state,max_attempts)
		SELECT args,kind,queue,'pending',max_attempts FROM app.river_job WHERE id=$1 RETURNING id)
		UPDATE app.webhook_events SET river_job_id=replacement.id FROM replacement WHERE river_job_id=$1`, old)
	p = start(t)
	f.await(t, p, `SELECT state='cancelled' FROM app.river_job WHERE id=$1`, old)
	f.assertSQL(t, `SELECT e.state='pending' AND j.state='pending' AND j.id<>$1 AND j.attempt=0
		AND NOT EXISTS (SELECT FROM app.mail_delivered WHERE delivery_id=$2)
		FROM app.webhook_events e JOIN app.river_job j ON e.river_job_id=j.id WHERE provider_event_id='msg_recover'`, old, lost)
	f.await(t, p, `SELECT e.state='blocked' AND e.blocked_reason='recipient_conflict' AND e.reference=$1
		FROM app.webhook_events e WHERE e.provider_event_id='msg_ambiguous'`, other)
	f.await(t, p, `SELECT e.state='blocked' AND c.owner='invitations' AND j.state='cancelled'
		FROM app.webhook_events e JOIN app.webhook_conflicts c ON e.id=c.receipt_id
		JOIN app.river_job j ON j.id=e.river_job_id WHERE e.provider_event_id='msg_conflict'`)
	f.exec(t, "ALTER TABLE app.mail_delivered ADD CONSTRAINT refuse_fact CHECK (false) NOT VALID")
	f.exec(t, `UPDATE app.river_job SET state='available',scheduled_at=clock_timestamp()
		WHERE id=(SELECT river_job_id FROM app.webhook_events WHERE provider_event_id='msg_recover')`)
	f.await(t, p, `SELECT e.state='pending' AND j.state='retryable' AND j.attempt>=1
		FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id WHERE e.provider_event_id='msg_recover'`)
	check(t, p.Stop())
	f.assertSQL(t, `SELECT provider_message_id IS NULL AND NOT EXISTS(SELECT FROM app.resend_bindings WHERE delivery_id=$1)
		AND NOT EXISTS(SELECT FROM app.mail_delivered WHERE delivery_id=$1) FROM app.mail_deliveries WHERE delivery_id=$1`, lost)
	f.exec(t, "ALTER TABLE app.mail_delivered DROP CONSTRAINT refuse_fact")
	f.exec(t, `UPDATE app.river_job SET scheduled_at=clock_timestamp() WHERE id=(
		SELECT river_job_id FROM app.webhook_events WHERE provider_event_id='msg_recover')`)
	p = start(t)
	f.await(t, p, `SELECT d.status='failed' AND d.last_error_code='mail_permanent' AND d.provider_message_id=$2
		AND e.state='completed' AND j.state='completed' AND e.reference=d.delivery_id::text
		FROM app.mail_deliveries d JOIN app.mail_delivered f USING(delivery_id)
		JOIN app.webhook_events e ON e.provider_event_id='msg_recover' JOIN app.river_job j ON e.river_job_id=j.id
		WHERE d.delivery_id=$1`, lost, accepted.ID)
	check(t, p.Stop())
	f.assertSQL(t, `SELECT d.status='sent' AND d.provider_message_id=$2 AND NOT EXISTS (
		SELECT FROM app.mail_delivered WHERE delivery_id=$1) FROM app.mail_deliveries d WHERE delivery_id=$1`, other, second.ID)
	if f.mailSrv.callsFor(lost) != 2 || f.mailSrv.callsFor(other) != 1 {
		t.Fatal("webhook changed Send count")
	}
	var records string
	check(t, f.admin.QueryRow(t.Context(), `SELECT (SELECT jsonb_agg(e)::text FROM app.webhook_events e)
		|| (SELECT jsonb_agg(c)::text FROM app.webhook_conflicts c)
		|| (SELECT jsonb_agg(j)::text FROM app.river_job j WHERE kind='webhook_v1')`).Scan(&records))
	for _, canary := range []string{trackedRecipient, second.To[0], "delivery subject canary", signingKey, f.mailSrv.apiKey} {
		if strings.Contains(records+f.api.Output()+f.logs.String(), canary) {
			t.Fatal("webhook disclosed private data")
		}
	}
}

func (f *webhookFlow) await(t *testing.T, p *probe.Process, sql string, args ...any) {
	t.Helper()
	query := "SELECT coalesce((" + sql + "),false)"
	awaitSQLOrDone(t, t.Context(), f.admin, p.Done(), p.Wait, 20*time.Second, 25*time.Millisecond, query, args...)
}

func (f *webhookFlow) testHTTP(t *testing.T) {
	auth := func(r *http.Request) *http.Request { return f.site.signed(t, r, "admin") }
	notSigned := auth(f.request(t, "POST", webhookPath, `{"type":"email.sent"}`))
	notSigned.Header.Set("Content-Type", "application/json")
	f.send(t, notSigned, 400, "invalid_request")
	if r := f.send(t, f.request(t, "GET", webhookPath, ""), 405, "method_not_allowed"); r.header.Get("Allow") != "POST" {
		t.Fatal("expected POST only")
	}
	for _, path := range []string{webhookPath + "/other", "/webhooks/%72esend"} {
		f.send(t, f.request(t, "POST", path, ""), 401, "unauthorized")
		f.send(t, auth(f.request(t, "POST", path, "")), 404, "not_found")
	}
	const other = `{"type":"email.opened"}`
	tampered := f.signedEvent(t, "msg_other", other)
	tampered.Header = f.signedEvent(t, "msg_other", other+" ").Header
	f.send(t, tampered, 400, "invalid_request")
	f.exec(t, "REVOKE SELECT ON app.webhook_events FROM invitations_app")
	f.send(t, f.signedEvent(t, "msg_other", other), 200, "")
	f.exec(t, "GRANT SELECT ON app.webhook_events TO invitations_app")
	f.send(t, f.signedEvent(t, "msg_bad_sent", `{"type":"email.sent"}`), 503, "unavailable")
	f.send(t, f.signedEvent(t, "msg_bad", `{"type":"email.delivered","data":{"email_id":"re_missing","to":["test@example.test"]}}`), 503, "unavailable")
	f.assertSQL(t, "SELECT NOT EXISTS (SELECT FROM app.webhook_events)")
	id := uuid.New().String()
	f.exec(t, "INSERT INTO app.invitations (id,team_id,created_by,email) VALUES ($1,$2,$3,$4)", id, f.site.team, f.site.account, email)
	command := func() *http.Request {
		r := f.request(t, "POST", collection+"/"+id+"/resends", "")
		r.Header.Set("Idempotency-Key", key)
		return r
	}
	unsigned := command()
	unsigned.Header = svixtest.Headers([]byte(signingKey), "msg_command", time.Now(), nil)
	f.send(t, unsigned, 401, "unauthorized")
	f.send(t, f.site.signed(t, command(), "stranger"), 403, "forbidden")
	f.send(t, auth(command()), 202, "")
	f.delivered(t, "msg_accepted", uuid.New().String(), "re_missing", email)
	f.assertSQL(t, `SELECT count(*)=1 AND (SELECT count(*) FROM app.invitation_resends)=1
		FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
		WHERE e.provider_event_id='msg_accepted' AND e.state='pending' AND j.kind='webhook_v1'`)
	if f.mailSrv.callsTotal() != 0 {
		t.Fatal("receipt attempted an outbound call")
	}
}
