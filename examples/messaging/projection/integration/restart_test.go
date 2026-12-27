//go:build integration

package projection_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"

	"example.com/backend/examples/messaging/projection"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type subscriber struct {
	Database   postgres.Config  `json:"database"`
	Broker     jetstream.Config `json:"broker"`
	Generation string           `json:"generation"`
}

func connect(t *testing.T, cfg jetstream.Config) *jetstream.Client {
	t.Helper()
	c, err := jetstream.Open(t.Context(), cfg)
	check(t, err)
	t.Cleanup(c.Conn.Close)
	return c
}

func (s subscriber) start(t *testing.T) func() {
	t.Helper()
	cfg, err := json.Marshal(s)
	check(t, err)
	proc := probe.StartProcess(t, probe.ProcessConfig{
		Env:    []string{"PROJECTION_SUBSCRIBER=" + string(cfg)},
		Stdout: os.Stdout,
		Stderr: os.Stderr,
	}, os.Args[0], "-test.run=^TestProjectionRepairAfterRestart$")
	kill := sync.OnceFunc(func() {
		_ = proc.Kill()
		err := proc.Wait()
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			t.Errorf("projection exited before termination: %v", err)
			return
		}
		if status, ok := exitErr.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
			t.Errorf("projection did not exit on SIGKILL: %v", err)
		}
	})
	t.Cleanup(kill)
	return kill
}

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pending := errors.New("condition is still false")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		if condition() {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatal("condition did not hold within 10 seconds")
	}
}

func startOrdered(t *testing.T, ctx context.Context, s runner.Ordered, cfg runner.Config) (func(context.Context) bool, <-chan error) {
	t.Helper()
	prepared := make(chan func(context.Context) bool, 1)
	s.BeforeIntake = func(_ context.Context, ready func(context.Context) bool) error {
		prepared <- ready
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, cfg) }()
	var ready func(context.Context) bool
	select {
	case ready = <-prepared:
	case err := <-done:
		t.Fatalf("subscriber exited before preparation: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return ready, done
}

func TestOrderedReadinessRequiresContinuationAccess(t *testing.T) {
	cluster := db(t)
	server := broker.StartProjection(t)
	admin := connectAdmin(t, cluster)
	cfg := runner.Config{
		Postgres: cluster.Config("projection_worker"), JetStream: server.Config(broker.ProjectionSubscriber),
		LogicalConsumer: logical, Durable: "PROJECTION_ORDERS", Generation: "test",
	}
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	ready, done := startOrdered(t, ctx, projection.Subscriber(), cfg)
	defer func() {
		stop()
		check(t, <-done)
	}()
	eventually(t, func() bool { return ready(ctx) })
	_, err := admin.Exec(ctx, "REVOKE UPDATE(publication_binding) ON app.inbox_revisions FROM projection_worker")
	check(t, err)
	if ready(ctx) {
		t.Fatal("ordered subscriber ready without continuation access")
	}
	_, err = admin.Exec(ctx, "GRANT UPDATE(publication_binding) ON app.inbox_revisions TO projection_worker")
	check(t, err)
	if !ready(ctx) {
		t.Fatal("ordered subscriber did not recover after restoring continuation access")
	}
}

func TestOrderedReadinessEndsBeforeLastDeliveryOnRepairFailure(t *testing.T) {
	cluster := db(t)
	server := broker.StartProjection(t)
	producer := connect(t, server.Config(broker.Publisher))
	cfg := runner.Config{
		Postgres: cluster.Config("projection_worker"), JetStream: server.Config(broker.ProjectionSubscriber),
		LogicalConsumer: logical, Durable: "PROJECTION_ORDERS", Generation: "test",
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool, handler := worker(t, cfg.Postgres)
	for i, m := range []event.Message{message(t, entity, 2, 2), message(t, entity, 1, 1)} {
		check(t, inbox.Process(ctx, pool, inbox.Delivery{
			LogicalConsumer: logical, Stream: "ORDERS", Generation: cfg.Generation, Sequence: uint64(i + 2), Message: m,
		}, handler))
	}
	entered, release := make(chan struct{}), make(chan struct{})
	failed := errors.New("repair failed")
	apply := func(ctx context.Context, _ pgx.Tx, _ inbox.Delivery, id event.Identity, _ struct{}) error {
		if id.Entity == entity {
			select {
			case <-entered:
				return failed
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		close(entered)
		<-release
		return context.Canceled
	}
	s := projection.Subscriber()
	s.BuildHandler = func() (inbox.Handler, error) {
		return inbox.HandleOrderedContinuation(func(d inbox.Delivery) (event.Identity, struct{}, error) {
			id, err := event.Parse(d.Message)
			return id, struct{}{}, err
		}, apply, "SELECT true", func(context.Context, pgx.Tx, inbox.Delivery, event.Identity) error { return failed }), nil
	}
	ready, done := startOrdered(t, ctx, s, cfg)
	defer func() {
		close(release)
		if err := <-done; !errors.Is(err, failed) {
			t.Errorf("repair failure lost: %v", err)
		}
	}()
	eventually(t, func() bool { return ready(ctx) })
	m := message(t, other, 1, 3)
	_, err := producer.Publish(ctx, "ORDERS", &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
	check(t, err)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	eventually(t, func() bool { return !ready(ctx) })
	check(t, ctx.Err())
}

func TestProjectionRepairAfterRestart(t *testing.T) {
	ctx := t.Context()
	if config := os.Getenv("PROJECTION_SUBSCRIBER"); config != "" {
		var s subscriber
		check(t, json.Unmarshal([]byte(config), &s))
		check(t, projection.Subscriber().Run(ctx, runner.Config{Postgres: s.Database, JetStream: s.Broker, Generation: s.Generation, LogicalConsumer: logical, Durable: "PROJECTION_ORDERS"}))
		return
	}
	cluster := db(t)
	server := broker.StartProjection(t)
	producer := connect(t, server.Config(broker.Publisher))
	stream, err := connect(t, server.Config(broker.Recovery)).JS.Stream(ctx, "ORDERS")
	check(t, err)
	s := subscriber{
		cluster.Config("projection_worker"), server.Config(broker.ProjectionSubscriber),
		stream.CachedInfo().Created.UTC().Format(time.RFC3339Nano),
	}
	progress, err := connect(t, s.Broker).JS.Consumer(ctx, "ORDERS", "PROJECTION_ORDERS")
	check(t, err)
	waitACK := func(seq uint64) {
		t.Helper()
		eventually(t, func() bool {
			info, err := progress.Info(ctx)
			check(t, err)
			return info.AckFloor.Stream == seq && info.NumAckPending == 0
		})
	}
	send := func(m event.Message) uint64 {
		t.Helper()
		ack, err := producer.Publish(ctx, "ORDERS", &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
		check(t, err)
		return ack.Sequence
	}
	one := message(t, entity, 1, 1)
	two := message(t, entity, 2, 7)
	neighbor := message(t, other, 1, 6)
	kill := s.start(t)
	parked := send(two)
	waitACK(parked)
	original := inbox.Delivery{Message: two, LogicalConsumer: logical, Stream: "ORDERS", Generation: s.Generation, Sequence: parked}
	inspect(t, cluster, `SELECT (SELECT event_id=$1 AND expected_predecessor=1 AND cause='missing_predecessor'
		FROM app.pending_event) AND NOT EXISTS (SELECT FROM app.inbox)
		AND (SELECT status='pending' AND delivery @> $2::jsonb FROM app.projection_changes WHERE event_id=$1)
		AND NOT EXISTS (SELECT FROM app.river_job) AND NOT EXISTS (SELECT FROM app.projection)`, event.ExtractID(two), original)
	waitACK(send(neighbor))
	inspect(t, cluster, `SELECT (SELECT entity=$1 AND quantity=6 FROM app.projection)
		AND (SELECT count(*) FROM app.inbox)=1 AND (SELECT count(*) FROM app.river_job)=1`, other)
	kill()

	verifyPublications(t, cluster, server, neighbor)
	observer := connectAdmin(t, cluster)
	_, err = observer.Exec(ctx, "UPDATE app.river_job SET finalized_at = now() - interval '30 days' WHERE state='completed'")
	check(t, err)
	predecessor := send(one)
	kill = s.start(t)
	waitACK(predecessor)
	pgtest.AwaitSQL(t, observer, 10*time.Second, 25*time.Millisecond,
		`SELECT EXISTS (SELECT FROM app.projection WHERE entity=$1 AND revision=2 AND quantity=7)`, entity)
	var duplicate uint64
	eventually(t, func() bool {
		duplicate = send(two)
		return duplicate > predecessor
	})
	waitACK(duplicate)
	kill()
	inspect(t, cluster, `SELECT NOT EXISTS (SELECT FROM app.pending_event)
		AND NOT EXISTS (SELECT FROM app.inbox_quarantine)
		AND (SELECT count(*) FROM app.inbox)=3
		AND (SELECT stream_sequence=$1 FROM app.inbox WHERE event_id=$2)
		AND (SELECT delivery @> $3::jsonb FROM app.projection_changes WHERE event_id=$2)
		AND (SELECT count(*) FROM app.projection_changes WHERE status='applied')=3
		AND (SELECT count(*) FROM app.river_job)=3`, parked, event.ExtractID(two), original)
	verifyPublications(t, cluster, server, one, two, neighbor)
}

func verifyPublications(t *testing.T, cluster *pgtest.Cluster, server *broker.Server, source ...event.Message) {
	t.Helper()
	ctx := t.Context()
	pool, _ := worker(t, cluster.Config("projection_worker"))
	publisher := connect(t, server.Config(broker.ProjectionPublisher))
	registry := jobs.NewRegistry()
	jobs.Register(registry, outbox.Queue, 2, &relay.Worker{Pool: pool, Policy: relay.VerifyRecordedPublication(projection.Authorize), Publish: publisher.Publish})
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- jobs.Run(run, pool, registry) }()
	defer func() {
		cancel()
		check(t, <-done)
	}()
	expected := make(map[string]event.Message)
	for _, m := range source {
		expected[event.ExtractID(m)] = m
	}
	admin := connectAdmin(t, cluster)
	pgtest.AwaitSQL(t, admin, 10*time.Second, 25*time.Millisecond,
		`SELECT count(*) = $1 FROM app.river_job WHERE state='completed'`, len(source))
	stream, err := connect(t, server.Config(broker.ProjectionRecovery)).JS.Stream(ctx, "PROJECTIONS")
	check(t, err)
	if stream.CachedInfo().State.Msgs != uint64(len(source)) {
		t.Fatal("wrong number of follow-ups")
	}
	for seq := uint64(1); seq <= uint64(len(source)); seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		check(t, err)
		id, err := event.Parse(event.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
		check(t, err)
		origin, ok := expected[id.CausationID]
		if !ok || id.Subject != "projection.applied.v1" || id.Source != "urn:example:projection" ||
			id.Type != "example.projection.applied.v1" || !bytes.Equal(msg.Data, origin.Data) {
			t.Fatalf("unexpected continuation at sequence %d", seq)
		}
		inspect(t, cluster, `SELECT EXISTS (SELECT FROM app.projection_changes c
			JOIN app.river_job j ON j.id=c.publication_job_id
			WHERE c.continuation_id=$1 AND c.event_id=$2 AND c.entity=$3 AND c.revision=$4
			AND j.args->>'event_id'=c.continuation_id::text
			AND j.metadata #>> '{publication,stream}'='PROJECTIONS'
			AND (j.metadata #>> '{publication,sequence}')::bigint=$5)`,
			id.ID, id.CausationID, id.Entity, id.Revision, seq)
		delete(expected, id.CausationID)
	}
}
