//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/tests/fixtures/broker"
)

func retainedInvitation(t *testing.T, db *pgx.Conn, invitation, eventID string, original *js.RawStreamMsg) event.Message {
	t.Helper()
	var pub outbox.PublishEventV1
	check(t, db.QueryRow(t.Context(), `SELECT args FROM app.river_job WHERE queue='publish'
		AND kind='publish_event_v1' AND state='completed' AND args->>'event_id'=$1
		AND metadata->'publication'->>'stream'=$2 AND (metadata->'publication'->>'sequence')::bigint=$3`,
		eventID, contract.Stream, original.Sequence).Scan(&pub))
	msg, err := pub.Message()
	check(t, err)
	id, created, err := contract.DecodeCreated(msg)
	check(t, err)
	if pub.Destination != contract.Stream || id.ID != eventID || created.InvitationID != invitation {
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
	for name, values := range msg.Header {
		if name != "traceparent" && !slices.Equal(copyMsg.Header[name], values) {
			t.Fatalf("changed immutable attribute %s", name)
		}
	}
}

func TestRestoreExpiredInvitationPublication(t *testing.T) {
	s := newEventMailSuite(t)
	ctx := t.Context()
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
	if before.AckFloor.Stream != 0 || before.NumPending != 1 || seq != 1 {
		t.Fatal("expected a single unconsumed publication")
	}
	s.fenceRuntime(t)

	cfg := stream.CachedInfo().Config
	cfg.MaxAge, cfg.Duplicates = time.Second, 500*time.Millisecond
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
	ack, err := operator.Publish(ctx, contract.Stream, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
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
	s.runMailWorkerUntil(t, "SELECT status='sent' FROM app.mail_deliveries WHERE source_id=$1", id)
	if _, ok := s.mailSrv.byKey(s.deliveryIDFor(t, id)); !ok || s.mailSrv.callsTotal() != 1 {
		t.Fatal("restored publication did not produce one accepted delivery")
	}
}
