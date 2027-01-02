//go:build integration

package adoption_test

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationObligations(t *testing.T) {
	t.Parallel()
	for _, profile := range []string{"jobs", "events"} {
		t.Run(profile, func(t *testing.T) {
			t.Parallel()
			i := adoptInvitations(t, profile)
			i.psql(t, "invitations", `BEGIN;
				CREATE ROLE invitations_worker LOGIN;
				GRANT USAGE ON SCHEMA app TO invitations_worker;
				ALTER ROLE invitations_worker IN DATABASE invitations SET search_path = app, pg_temp;
				COMMIT;`)
			previous := i.scratch + "/api"
			extensionRevoke, extensionGrant := "REVOKE SELECT ON app.invitation_mail_source FROM invitations_worker", "GRANT SELECT ON app.invitation_mail_source TO invitations_worker"
			if profile == "jobs" {
				i.buildMailRelease(t)
				previous = i.scratch + "/previous-api"
				i.runMigrator(t, i.scratch+"/previous-migrate", "invitations", "applied=7")
			} else {
				i.migrate(t, "invitations", "applied=6")
				extensionRevoke, extensionGrant = "REVOKE SELECT ON app.river_queue FROM invitations_worker", "GRANT SELECT ON app.river_queue TO invitations_worker"
			}
			i.psql(t, "invitations", "GRANT CONNECT ON DATABASE invitations TO invitations_app")
			i.seedInvitations(t)
			logs := i.relayFault(t, previous, "TestInvitationsCommitLoss")
			invitationDiagnostic(t, logs, "commit", "outcome_unknown", "deadline")
			before := i.obligation(t, profile)

			i.migrate(t, "invitations", "applied=0")
			for _, change := range []struct{ revoke, grant, want string }{
				{"REVOKE SELECT ON app.invitation_accounts FROM invitations_app", "GRANT SELECT ON app.invitation_accounts TO invitations_app", `migration_postconditions check=Base.VerifySQL cause="expected true"`},
				{extensionRevoke, extensionGrant, `migration_postconditions check=Extra[0].VerifySQL cause="expected true"`},
			} {
				i.psql(t, "invitations", change.revoke+";")
				i.migrate(t, "invitations", change.want)
				i.psql(t, "invitations", change.grant+";")
			}
			if profile == "jobs" {
				i.psql(t, "invitations", "REVOKE INSERT(source_id) ON app.mail_deliveries FROM invitations_app")
				i.migrate(t, "invitations", `migration_postconditions check=mail.app_producer cause="expected true"`)
				i.psql(t, "invitations", "GRANT INSERT(source_id) ON app.mail_deliveries TO invitations_app")
			}
			i.migrate(t, "invitations", "applied=0")
			if i.obligation(t, profile) != before {
				t.Fatal("migration changed the accepted decision or pending obligation")
			}

			i.psql(t, "invitations", "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM invitations_app")
			refused := i.serveInvitations(t, invitationDB)
			expectExit(t, refused, 1)
			if !strings.Contains(i.output(t, refused), "phase=startup outcome=failed cause=postgres_target") {
				t.Fatal("expected a startup refusal without enqueue privileges")
			}
			i.psql(t, "invitations", "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_app")
			replacement := i.serveInvitations(t, invitationDB)
			i.probe(t, "TestInvitationEnqueueFailure")
			if profile == "jobs" {
				i.pauseInvitations(t)
				i.probe(t, "TestInvitationIntakePaused")
			}
			i.probe(t, "TestInvitationRecovery")
			if i.obligation(t, profile) != before {
				t.Fatal("authorized replay replaced the accepted decision or its obligation")
			}
			if profile == "jobs" {
				i.runDispatch(t, replacement)
			} else {
				stop(t, replacement)
			}
			check(t, probe.StopPostgres(i.pg))
		})
	}
}

func (i *invitations) buildMailRelease(t *testing.T) {
	t.Helper()
	i.compile(t, i.checkout, i.scratch+"/worker", "build", "./"+productService+"/jobs/cmd/worker")
	adoptiontest.Binary(t, i.scratch+"/worker").Reject(t, "github.com/nats-io/", "github.com/pressly/goose/v3", "golang.org/x/oauth2")
	source := os.Getenv("NILSHIFT_INVITATIONS_PREVIOUS")
	if source == "" {
		source = previousProductRoot(t, "invitations")
	}
	for _, name := range []string{"api", "migrate", "worker"} {
		bin := i.scratch + "/previous-" + name
		i.compile(t, source, bin, "build", "./tests/integration/invitations/jobs/cmd/"+name)
		old := sha256.Sum256(read(t, bin))
		current := sha256.Sum256(read(t, i.scratch+"/"+name))
		if old == current {
			t.Fatalf("previous and adopted %s binaries are identical", name)
		}
		t.Logf("%s linux/%s previous=sha256:%x adopted=sha256:%x", name, i.arch, old, current)
	}
}

func (i *invitations) pauseInvitations(t *testing.T) {
	t.Helper()
	i.psql(t, "invitations", `ALTER TABLE app.request_receipt ENABLE ROW LEVEL SECURITY;
		CREATE POLICY replay_only ON app.request_receipt FOR SELECT TO invitations_app USING (true)`)
}

func (i *invitations) runDispatch(t *testing.T, replacement string) {
	t.Helper()
	config := i.scratch + "/invitations_worker"
	password := probe.Password()
	mailKey := probe.Password()
	write(t, config+"/password", password)
	write(t, config+"/ca.crt", read(t, i.scratch+"/probe/ca.crt"))
	write(t, config+"/mail.crt", probe.IssueTLS(t, i.scratch, "mail"))
	write(t, i.scratch+"/mail/api_key", mailKey)
	write(t, i.scratch+"/mail/invitation", []byte(i.psql(t, "invitations", "SELECT id FROM app.invitations")))
	write(t, config+"/mail_api_key", mailKey)
	write(t, config+"/worker.yaml", read(t, i.checkout+"/"+productService+"/jobs/cmd/worker/worker.yaml"))
	mailSrv := i.start(t, "65532:65532", "/case", []string{
		"--mount", bind(i.scratch+"/case", "/case"),
		"--mount", bind(i.scratch+"/mail", "/mail"),
	}, i.runtime, "-test.v", "-test.timeout=15m", "-test.run=^TestInvitationMailProvider$")
	waitLog(t, mailSrv, "mail ready")
	i.psql(t, "invitations", fmt.Sprintf(`ALTER ROLE invitations_worker PASSWORD '%s';
		GRANT CONNECT ON DATABASE invitations TO invitations_worker;`, password))
	dispatch := func(binary, want string) {
		t.Helper()
		id := i.start(t, "65532:65532", "/worker", []string{
			"--mount", bind(binary, "/worker"),
			"--mount", bind(i.scratch+"/hosts", "/etc/hosts"),
			"--mount", bind(config, "/config"),
		}, i.runtime, "-f", "/config/worker.yaml")
		i.waitSent(t, id, want)
		stop(t, id)
		i.output(t, id)
		if i.psql(t, "postgres", "SELECT count(*) FROM pg_stat_activity WHERE usename='invitations_worker'") != "0" {
			t.Fatal("worker kept a session after shutdown")
		}
	}

	before := i.mailEvidence(t)
	dispatch(i.scratch+"/worker", "1")
	if i.mailEvidence(t) != before {
		t.Fatal("candidate worker replaced previous work")
	}
	i.psql(t, "invitations", `DROP POLICY replay_only ON app.request_receipt;
		ALTER TABLE app.request_receipt DISABLE ROW LEVEL SECURITY`)
	i.probe(t, "TestInvitationResend")
	before = i.mailEvidence(t)
	i.probe(t, "TestInvitationResendReplay")
	stop(t, replacement)
	i.pauseInvitations(t)
	previous := i.startApp(t, i.scratch+"/previous-api", "previous.yaml", i.baseConfig)
	i.probe(t, "TestInvitationIntakePaused")
	i.probe(t, "TestInvitationResendReplay")
	stop(t, previous)
	dispatch(i.scratch+"/previous-worker", "2")
	if i.mailEvidence(t) != before {
		t.Fatal("rollback changed the receipts, quota or accepted work")
	}
	if strings.Count(i.output(t, mailSrv), "accepted invitation mail") != 2 {
		t.Fatal("expected one provider acceptance per delivery")
	}
}

func (i *invitations) mailEvidence(t *testing.T) string {
	t.Helper()
	return i.psql(t, "invitations", `SELECT
		(SELECT to_jsonb(i) FROM app.invitations i),
		(SELECT to_jsonb(s) FROM app.invitation_resends s),
		(SELECT jsonb_agg(r ORDER BY operation) FROM app.request_receipt r),
		(SELECT jsonb_agg((delivery_id,delivery_key,source_kind,source_id,template_name,template_version,send_by,created_at)
			ORDER BY delivery_key) FROM app.mail_deliveries),
		(SELECT jsonb_agg((id,kind,queue,args) ORDER BY id) FROM app.river_job)`)
}

func (i *invitations) waitSent(t *testing.T, id, want string) {
	t.Helper()
	pollCtx, pollCancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer pollCancel()
	pending := errors.New("delivery not yet completed")
	_, err := backoff.Retry(pollCtx, func() (struct{}, error) {
		if i.psql(t, "invitations", `SELECT count(*) FROM app.mail_deliveries d
			JOIN app.river_job j ON j.id=d.river_job_id AND j.args=jsonb_build_object('delivery_id',d.delivery_id)
			WHERE d.status='sent' AND d.provider_name='resend' AND d.provider_message_id='adopt-'||d.delivery_id::text
				AND d.attempt_count=1 AND d.finalized_at IS NOT NULL AND j.state='completed' AND j.attempt=1
				AND j.kind='mail_send_v1' AND j.queue='mail'`) == want {
			return struct{}{}, nil
		}
		if docker(t, "inspect", "--format", "{{.State.Running}}", id) != "true" {
			return struct{}{}, backoff.Permanent(errors.New("worker stopped before completing mail delivery"))
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(100*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("expected %s completed mail deliveries: %v", want, err)
	}
}

func (i *invitations) obligation(t *testing.T, profile string) string {
	t.Helper()
	query := `SELECT to_jsonb(i), to_jsonb(r), j.id, j.kind, j.queue, j.args FROM app.invitations i
		JOIN app.request_receipt r ON r.response->>'id'=i.id::text AND r.tenant_id=i.team_id
			AND r.principal_id=i.created_by AND r.operation='invitations.create' AND r.http_status=201
		CROSS JOIN app.river_job j
		WHERE (SELECT count(*) FROM app.invitations)=1 AND (SELECT count(*) FROM app.request_receipt)=1
			AND (SELECT count(*) FROM app.river_job)=1 AND j.state='available' AND j.attempt=0`
	if profile == "jobs" {
		query += ` AND j.kind='mail_send_v1' AND j.queue='mail'
			AND NOT EXISTS(TABLE app.invitation_resends)
			AND (SELECT count(*)=1 AND bool_and(source_kind='invitation' AND source_id=i.id
				AND delivery_key='invitation:'||i.id::text AND template_name='invitation'
				AND template_version=1 AND status='pending' AND attempt_count=0 AND river_job_id IS NULL
				AND j.args=jsonb_build_object('delivery_id',delivery_id))
				FROM app.mail_deliveries)`
	} else {
		query += ` AND j.kind='publish_event' AND j.args->>'stream'='INVITATIONS'
			AND j.args->>'event_id' IS NOT NULL AND length(j.args->>'data')>0`

		raw := i.psql(t, "invitations", "SELECT json_build_object('id',i.id,'args',j.args) FROM app.invitations i CROSS JOIN app.river_job j")
		var pair struct {
			ID   string              `json:"id"`
			Args outbox.PublishEvent `json:"args"`
		}
		if err := json.Unmarshal([]byte(raw), &pair); err != nil {
			t.Fatal(err)
		}
		id, _, err := event.Decode(pair.Args.Data)
		if err != nil || id.Subject != "invitations.created.v1" || id.Entity != pair.ID || id.ID != pair.Args.EventID {
			t.Fatal("wrong invitation event", err)
		}
	}
	snapshot := i.psql(t, "invitations", query)
	if snapshot == "" {
		t.Fatal("expected one invitation, one matching receipt and one pending obligation")
	}
	return snapshot
}
