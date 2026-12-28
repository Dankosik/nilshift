//go:build integration

package loyalty_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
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
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func await(t *testing.T, what string, ready func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func salesStream(t *testing.T) (js.JetStream, js.Consumer) {
	t.Helper()
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "nats-server", "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", dir, "--ports_file_dir", dir)
	cmd.Stderr = os.Stderr
	check(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Wait() })
	file := filepath.Join(dir, fmt.Sprintf("nats-server_%d.ports", cmd.Process.Pid))
	var ports struct {
		NATS []string `json:"nats"`
	}
	await(t, "NATS port", func() bool {
		data, err := os.ReadFile(file)
		return err == nil && json.Unmarshal(data, &ports) == nil && len(ports.NATS) == 1
	})
	conn, err := nats.Connect(ports.NATS[0], nats.NoReconnect(), nats.IgnoreDiscoveredServers())
	check(t, err)
	t.Cleanup(conn.Close)
	j, err := js.New(conn)
	check(t, err)
	stream, err := j.CreateStream(t.Context(), js.StreamConfig{Name: "SALES", Subjects: []string{subject}})
	check(t, err)
	consumer, err := stream.CreateConsumer(t.Context(), js.ConsumerConfig{
		Durable: "loyalty", FilterSubject: subject, AckPolicy: js.AckExplicitPolicy,
		MaxDeliver: 3, AckWait: 3 * time.Second, MaxRequestExpires: 2 * time.Second,
	})
	check(t, err)
	return j, consumer
}

func deliveries(t *testing.T, pg *pgtest.Cluster, owner string) func(inbox.Handler, event.Message) int {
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
	j, consumer := salesStream(t)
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
		defer func() {
			cancel()
			check(t, <-done)
		}()
		await(t, "consumer ACK", func() bool {
			info, err := consumer.Info(ctx)
			check(t, err)
			return info.AckFloor.Stream == pub.Sequence && info.NumAckPending == 0
		})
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
