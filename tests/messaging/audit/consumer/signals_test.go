//go:build integration

package consumer_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/codes"

	consumer "example.com/backend/examples/audit"
	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/broker"
)

func draftMessage(t *testing.T, id string, quantity int32) event.Message {
	t.Helper()
	m, err := drafted.Encode(id, time.Unix(1700000000, 0), &v1.OrderDrafted{
		DraftId:       "018f6be9-72e8-724f-810a-6181444396ef",
		ProductId:     "c3ea8174-bda8-4d58-a270-8c8fe353628a",
		Quantity:      &quantity,
		AmountMinor:   new(int64(0)),
		Currency:      "USD",
		OfferRevision: new(int64(7)),
	})
	check(t, err)
	return m
}

func hookedAuditHandler(received func() error, beforeRecord func(context.Context, pgx.Tx) error) inbox.Handler {
	return inbox.Handle(logical, func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
		if err := received(); err != nil {
			return event.Identity{}, nil, err
		}
		return drafted.Contract.Decode(m)
	}, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
		if err := beforeRecord(ctx, tx); err != nil {
			return err
		}
		return consumer.Record(ctx, tx, d, id, fact)
	})
}

func pollUntil(t *testing.T, ctx context.Context, interval time.Duration, desc string, ready func() (bool, error)) {
	t.Helper()
	pending := errors.New(desc)
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		ok, err := ready()
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if ok {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(interval)), backoff.WithMaxElapsedTime(0))
	check(t, err)
}

func testInboxCommitSignals(t *testing.T, pool *pgxpool.Pool, admin *pgx.Conn) {
	const (
		streamName = "ORDERS"
		generation = "g1"
		durable    = "AUDIT_ORDER_DRAFTED"
	)

	server := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)

	connect := func(role string) *jetstream.Client {
		c, err := jetstream.Open(ctx, server.Config(role))
		check(t, err)
		t.Cleanup(c.Conn.Close)
		return c
	}
	publisher := connect(broker.Publisher)
	subscriber := connect(broker.Subscriber)
	observer := connect(broker.AuditObserver)

	send := func(m event.Message, seq uint64) {
		t.Helper()
		ack, err := publisher.JS.PublishMsg(ctx, &nats.Msg{Subject: m.Subject, Data: m.Data})
		check(t, err)
		if ack.Duplicate || ack.Sequence != seq {
			t.Fatalf("publication at %d: %+v", seq, ack)
		}
	}

	_, err := admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE=current_setting('test.sqlstate'), MESSAGE='private-sql-marker';
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (current_setting('test.sqlstate', true) <> '') EXECUTE FUNCTION app.reject_commit()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS reject_commit ON app.audit_entry;
			DROP FUNCTION IF EXISTS app.reject_commit()`)
	})
	runner, err := inbox.NewSubscriber(ctx, pool)
	check(t, err)
	sub, err := subscriber.JS.Consumer(ctx, streamName, durable)
	check(t, err)
	signals, err := observer.Conn.SubscribeSync("$JS.ACK." + streamName + "." + durable + ".>")
	check(t, err)
	check(t, observer.Conn.FlushWithContext(ctx))
	first := draftMessage(t, uuid.NewV7().String(), 2)
	conflict := draftMessage(t, broker.ID(t, first), 4)
	fresh := draftMessage(t, uuid.NewV7().String(), 1)
	receive := func(code, want string, attempts uint64, pending int) {
		t.Helper()
		run, stop := context.WithTimeout(ctx, 7*time.Second)
		defer stop()
		handled := false
		handler := hookedAuditHandler(func() error {
			handled = true
			stop()
			if code == "uncommitted quarantine" {
				return inbox.ErrQuarantined
			}
			return nil
		}, func(work context.Context, tx pgx.Tx) error {
			if code != "" {
				if _, err := tx.Exec(work, "SELECT set_config('test.sqlstate', $1, true)", code); err != nil {
					return err
				}
			}
			return nil
		})
		check(t, runner.Run(run, sub, logical, generation, handler))
		if !handled {
			t.Fatalf("commit %q: subscriber exited without handling a delivery", code)
		}
		if want != "" {
			got, err := signals.NextMsg(time.Second)
			check(t, err)
			if !strings.HasPrefix(string(got.Data), want) {
				t.Fatalf("commit %q: got %q, want %q", code, got.Data, want)
			}
		}
		pollUntil(t, ctx, 20*time.Millisecond, "waiting for consumer ack pending count", func() (bool, error) {
			info, err := sub.Info(ctx)
			if err != nil {
				return false, err
			}
			if info.Delivered.Consumer > attempts {
				return false, backoff.Permanent(fmt.Errorf("commit %q: got %d attempts, want %d", code, info.Delivered.Consumer, attempts))
			}
			if info.Delivered.Consumer != attempts {
				return false, fmt.Errorf("commit %q: got %d attempts, want %d", code, info.Delivered.Consumer, attempts)
			}
			return info.NumAckPending == pending, nil
		})
		check(t, observer.Conn.FlushWithContext(ctx))
		n, _, err := signals.Pending()
		check(t, err)
		if n != 0 {
			t.Fatalf("commit %q: %d unexpected broker signals", code, n)
		}
	}

	type logEntry struct {
		Msg             string `json:"msg"`
		ProcessingCause string `json:"processing_cause"`
		BrokerCause     string `json:"broker_cause"`
	}
	logs := oteltest.CaptureLogs(t)
	send(first, 1)
	receive(pgerrcode.SerializationFailure, "", 1, 1)
	spans := oteltest.RecordSpans(t)
	receive(pgerrcode.StatementCompletionUnknown, "", 2, 1)
	var marked bool
	for _, span := range spans.Ended() {
		if span.Name() == "inbox.receive" && span.Status().Code == codes.Error {
			marked = true
		}
	}
	if !marked {
		t.Fatal("uncertain commit missing error status on inbox.receive")
	}
	var aborted, uncertain bool
	rawLogs := logs.String()
	if strings.Contains(rawLogs, "private-sql-marker") {
		t.Fatal("subscriber logged private SQL details")
	}
	for line := range strings.Lines(rawLogs) {
		var entry logEntry
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		if entry.Msg == "inbox_retry" && entry.ProcessingCause == "40001" {
			aborted = true
		}
		if entry.Msg == "inbox_uncertain" && entry.ProcessingCause == "unknown" {
			uncertain = true
		}
	}
	if !aborted || !uncertain {
		t.Fatalf("missing commit diagnostics: aborted=%t uncertain=%t logs=%s", aborted, uncertain, rawLogs)
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox)
		AND NOT EXISTS(SELECT FROM app.audit_entry) AND NOT EXISTS(SELECT FROM app.inbox_quarantine)`)
	receive("", "+ACK", 3, 0)
	send(conflict, 2)
	receive("uncommitted quarantine", "", 4, 1)
	receive("", "+TERM", 5, 0)
	var termSent, termUncertain bool
	for line := range strings.Lines(logs.String()) {
		var entry logEntry
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		if entry.Msg == "inbox_term_sent" {
			termSent = true
		}
		if entry.Msg == "inbox_term_uncertain" {
			termUncertain = true
		}
	}
	if !termSent || termUncertain {
		t.Fatalf("successful terminal signal send was not reported: sent=%t uncertain=%t", termSent, termUncertain)
	}
	expectSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.inbox)
		AND (SELECT count(*)=1 FROM app.audit_entry)
		AND (SELECT count(*)=1 FROM app.inbox_quarantine WHERE stream_sequence=2 AND failure_code='conflict')`)

	send(fresh, 3)
	logs.Reset()
	run, stop := context.WithTimeout(ctx, 7*time.Second)
	defer stop()
	err = runner.Run(run, sub, logical, generation, hookedAuditHandler(func() error { return nil }, func(context.Context, pgx.Tx) error {
		stop()
		subscriber.Conn.Close()
		return fmt.Errorf("private-handler-marker: %w", context.DeadlineExceeded)
	}))
	check(t, err)
	rawLogs = logs.String()
	var deadlineRetry, hasBrokerCause bool
	for line := range strings.Lines(rawLogs) {
		var entry logEntry
		if json.Unmarshal([]byte(line), &entry) != nil {
			continue
		}
		if entry.Msg == "inbox_retry" && entry.ProcessingCause == "deadline" {
			deadlineRetry = true
		}
		if entry.BrokerCause != "" {
			hasBrokerCause = true
		}
	}
	if strings.Contains(rawLogs, "private-handler-marker") || !deadlineRetry || hasBrokerCause || strings.Contains(rawLogs, `"broker_cause"`) {
		t.Fatalf("unacknowledged failure must report only the handler timeout without leaking details: %s", rawLogs)
	}
}
