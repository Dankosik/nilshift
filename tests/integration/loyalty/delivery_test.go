//go:build integration

package loyalty_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func salesStream(t *testing.T) js.JetStream {
	t.Helper()
	dir := t.TempDir()
	server := probe.StartProcess(t, probe.ProcessConfig{}, "nats-server", "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", dir, "--ports_file_dir", dir)
	file := filepath.Join(dir, fmt.Sprintf("nats-server_%d.ports", server.PID()))
	var ports struct {
		NATS []string `json:"nats"`
	}
	startup, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	for {
		data, err := os.ReadFile(file)
		if err == nil && json.Unmarshal(data, &ports) == nil && len(ports.NATS) == 1 {
			break
		}
		select {
		case <-startup.Done():
			t.Fatalf("waiting for NATS port: %v", startup.Err())
		case <-server.Done():
			t.Fatalf("NATS exited: %s", server.Stderr())
		case <-time.After(20 * time.Millisecond):
		}
	}
	conn, err := nats.Connect(ports.NATS[0], nats.NoReconnect(), nats.IgnoreDiscoveredServers())
	check(t, err)
	t.Cleanup(conn.Close)
	j, err := js.New(conn)
	check(t, err)
	_, err = j.CreateStream(startup, js.StreamConfig{Name: "SALES", Subjects: []string{subject}})
	check(t, err)
	return j
}

func deliveries(t *testing.T, pg *pgtest.Cluster, j js.JetStream, owner string) func(inbox.Handler, event.Message) int {
	t.Helper()
	pg.Prepare(t, owner, "worker")
	postgrestest.PSQL(t, pg.Container, owner, pgtest.ReadSQL(t, "internal/platform/inbox/consume/schema.sql")+`
		CREATE TABLE app.credits (sale_id text PRIMARY KEY, member_id text NOT NULL, points int NOT NULL);
		GRANT INSERT ON app.credits TO :"worker";`, "-v", "worker="+owner+"_worker")
	startup, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	pool, err := postgres.NewWorkerPool(startup, owner, pg.Config(owner+"_worker"))
	check(t, err)
	t.Cleanup(pool.Close)
	subscriber, err := inbox.NewSubscriber(startup, pool)
	check(t, err)
	consumer, err := j.CreateConsumer(t.Context(), "SALES", js.ConsumerConfig{
		Durable: owner, FilterSubject: subject, DeliverPolicy: js.DeliverNewPolicy, AckPolicy: js.AckExplicitPolicy,
		MaxDeliver: 3, AckWait: 3 * time.Second, MaxRequestExpires: 2 * time.Second,
	})
	check(t, err)
	signals, err := j.Conn().SubscribeSync("$JS.ACK.SALES." + owner + ".>")
	check(t, err)
	return func(reader inbox.Handler, msg event.Message) int {
		t.Helper()
		id, err := event.Parse(msg)
		check(t, err)
		pub, err := j.Publish(t.Context(), msg.Subject, msg.Data, js.WithExpectStream("SALES"))
		check(t, err)
		if pub.Duplicate {
			t.Fatal("broker suppressed delivery")
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- subscriber.Run(ctx, consumer, "loyalty", "local", reader) }()
		signal, err := signals.NextMsg(5 * time.Second)
		cancel()
		check(t, <-done)
		check(t, err)
		info, err := consumer.Info(t.Context())
		check(t, err)
		if string(signal.Data) != "+ACK" || info.AckFloor.Stream != pub.Sequence || info.NumAckPending != 0 {
			t.Fatalf("delivery %d: signal %q, ACK floor %d, pending %d", pub.Sequence, signal.Data, info.AckFloor.Stream, info.NumAckPending)
		}
		got := postgrestest.PSQL(t, pg.Container, owner, `
			SELECT c.points FROM app.credits c JOIN app.inbox i ON i.entity_id=c.sale_id
			WHERE i.logical_consumer='loyalty' AND i.event_id=:'event' AND i.payload_sha256=:'digest' AND i.subject=:'subject'
			  AND c.sale_id=:'sale' AND c.member_id='alice'
			  AND NOT EXISTS (SELECT FROM app.inbox_quarantine)`,
			"-v", "event="+id.ID, "-v", "digest="+id.DigestHex(), "-v", "subject="+id.Subject, "-v", "sale="+id.Entity)
		points, err := strconv.Atoi(got)
		if err != nil {
			t.Fatalf("ACK %d for %s without one matching receipt and credit: %q", pub.Sequence, id.Entity, got)
		}
		t.Logf("ACK %d for %s: %d points", pub.Sequence, id.Entity, points)
		return points
	}
}
