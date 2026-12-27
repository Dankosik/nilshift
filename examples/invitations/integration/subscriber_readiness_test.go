//go:build integration

package integration_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestEventMailSubscriberReadiness(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionMailDB(t, cluster)
	admin := connectConn(t, cluster.AdminDSN("mail"))
	server := broker.StartInvitations(t)
	pub := connect(t, server, broker.Publisher)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	observer, err := connect(t, server, broker.MailSubscriber).JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	probes := make(chan func(context.Context) bool, 1)
	spec := runner.Subscriber{
		Owner: "mail", ServiceName: "mail-subscriber",
		Stream: contract.Stream, Subject: contract.Created.Subject,
		CheckAccess: mailsub.CheckAccess,
		Apply:       func(string) (inbox.Handler, error) { return mailsub.NewApply() },
		BeforeIntake: func(_ context.Context, ready func(context.Context) bool) error {
			probes <- ready
			return nil
		},
	}
	done, exit, stop := startBackground(t, ctx, func(run context.Context) error {
		return spec.Run(run, runner.Config{
			Postgres: cluster.Config("mail_worker"), JetStream: server.Config(broker.MailSubscriber),
			LogicalConsumer: mailsub.LogicalConsumer, Durable: mailsub.DefaultDurable, Generation: "g1",
		})
	})
	var ready func(context.Context) bool
	select {
	case <-done:
		t.Fatalf("subscriber exited before preparation: %v", exit())
	case ready = <-probes:
	}
	awaitCondOrDone(t, ctx, "mail subscriber ready", done, exit, func() bool { return ready(ctx) })
	_, err = admin.Exec(ctx, `REVOKE UPDATE (provider_message_id) ON app.mail_deliveries FROM mail_worker;
		REVOKE SELECT ON app.mail_deliveries FROM mail_worker;
		GRANT SELECT (source_kind, source_id, template_name, template_version, delivery_key) ON app.mail_deliveries TO mail_worker`)
	check(t, err)
	if !ready(ctx) {
		t.Fatal("subscriber requires delivery worker rights")
	}
	for _, privilege := range []string{
		"SELECT (delivery_key) ON app.mail_deliveries",
		"INSERT (send_by) ON app.mail_deliveries",
		"INSERT (args) ON app.river_job",
	} {
		_, err = admin.Exec(ctx, "REVOKE "+privilege+" FROM mail_worker")
		check(t, err)
		if ready(ctx) {
			t.Fatalf("ready without %s", privilege)
		}
		_, err = admin.Exec(ctx, "GRANT "+privilege+" TO mail_worker")
		check(t, err)
		if !ready(ctx) {
			t.Fatalf("not ready after restoring %s", privilege)
		}
	}
	eventID, invID := uuid.NewV7().String(), uuid.NewV7().String()
	msg, err := contract.EncodeCreated(eventID, invID, time.Now())
	check(t, err)
	ack, err := pub.Publish(ctx, contract.Stream, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
	check(t, err)
	awaitCondOrDone(t, ctx, "mail event acknowledged", done, exit, func() bool {
		info, err := observer.Info(ctx)
		return err == nil && info.AckFloor.Stream == ack.Sequence && info.NumAckPending == 0
	})
	expect(t, admin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1 AND stream_sequence=$3)
		AND (SELECT count(*)=1 FROM app.mail_deliveries d JOIN app.river_job j
			ON j.args->>'delivery_id'=d.delivery_id::text WHERE d.source_id=$2
			AND d.status='pending' AND j.queue='mail' AND j.state='available')`, eventID, invID, ack.Sequence)
	check(t, stop())
}
