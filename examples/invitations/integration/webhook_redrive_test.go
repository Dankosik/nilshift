//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	delivery "example.com/backend/internal/platform/resenddelivery"
	"example.com/backend/internal/platform/webhook/ingest"
)

func TestResendRedrive(t *testing.T) {
	f := newWebhookFlow(t)
	recipients, err := f.source.Open()
	check(t, err)
	tracker := delivery.Tracker{Recipients: recipients, Retrieve: f.client.Retrieve}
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
	f.exec(t, `UPDATE app.river_job SET max_attempts=1 WHERE kind='webhook_v1';
 CREATE FUNCTION app.refuse_fact() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'fact unavailable'; END $$;
 CREATE TRIGGER refuse_fact BEFORE INSERT ON app.mail_delivered
 FOR EACH ROW EXECUTE FUNCTION app.refuse_fact()`)
	cfg.MaxWorkers = 1
	done, errFn, stop := startBackground(t, t.Context(), func(ctx context.Context) error { return trackedMail.Run(ctx, f.pool, cfg) })
	awaitSQLOrDone(t, t.Context(), f.admin, done, errFn, 15*time.Second, 20*time.Millisecond, `SELECT EXISTS(
 SELECT FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
 WHERE e.state='pending' AND j.state='discarded' AND j.attempt=j.max_attempts)`)
	check(t, stop())
	f.exec(t, `DROP TRIGGER refuse_fact ON app.mail_delivered; DROP FUNCTION app.refuse_fact();
 DELETE FROM app.river_job WHERE kind='webhook_v1'`)
	applyNotice(t, f.dispatchSuite, tracker, signedDelivery(t, tracker, id, msg.ID, trackedRecipient), delivery.AwaitBinding, delivery.Applied)
	f.delivered(t, "msg_mismatch", id, msg.ID, "another@example.test")
	f.delivered(t, "msg_unknown", uuid.NewV7().String(), "re_unknown", trackedRecipient)
	f.exec(t, "UPDATE app.river_job SET state='cancelled',finalized_at=now() WHERE kind='webhook_v1'")
	for _, tc := range []struct{ event, want string }{
		{"msg_match", "already_applied"}, {"msg_mismatch", "disputed"}, {"msg_unknown", "unbound"},
	} {
		event, want := tc.event, tc.want
		t.Run(event, func(t *testing.T) {
			command := ingest.Review{OperationID: uuid.NewV7().String(), EvidenceID: uuid.NewV7().String(), Action: ingest.Retry}
			check(t, f.admin.QueryRow(t.Context(), "SELECT id FROM app.webhook_events WHERE provider_event_id=$1", event).Scan(&command.ReceiptID))
			if _, err := delivery.Redrive(t.Context(), f.pool, tracker, command); !errors.Is(err, ingest.ErrReview) {
				t.Fatalf("worker authorized to review: %v", err)
			}
			foreign := tracker
			other := f.source
			other.SourceID = "resend:other"
			foreign.Recipients, err = other.Open()
			check(t, err)
			if _, err := delivery.Redrive(t.Context(), op, foreign, command); !errors.Is(err, ingest.ErrReview) {
				t.Fatalf("foreign subscription authorized: %v", err)
			}
			got, err := delivery.Redrive(t.Context(), op, tracker, command)
			check(t, err)
			if got != want {
				t.Fatalf("got %s, expected %s", got, want)
			}
			again, err := delivery.Redrive(t.Context(), op, tracker, command)
			check(t, err)
			if again != got {
				t.Fatal("operator replay changed decision")
			}
			command.EvidenceID = uuid.NewV7().String()
			if _, err := delivery.Redrive(t.Context(), op, tracker, command); !errors.Is(err, ingest.ErrReview) {
				t.Fatalf("operator replay accepted changed evidence: %v", err)
			}
		})
	}
	f.assertSQL(t, `SELECT count(*)=1 AND bool_and(e.state='completed' AND e.outcome='already_applied' AND e.reference=$1
 AND e.river_job_id IS NOT NULL AND j.id IS NULL)
 AND (SELECT count(*) FROM app.mail_delivered)=1 AND (SELECT count(*) FROM app.webhook_events WHERE state='blocked')=2
 AND NOT EXISTS(SELECT FROM app.river_job WHERE kind='webhook_v1' AND state<>'cancelled')
 FROM app.webhook_events e LEFT JOIN app.river_job j ON j.id=e.river_job_id WHERE e.provider_event_id='msg_match'`, id)
	if f.mailSrv.callsFor(id) != 1 {
		t.Fatal("operator repeated Send")
	}
}
