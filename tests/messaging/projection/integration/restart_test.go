//go:build integration

package projection_test

import (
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

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/messaging/projection"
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
	}, os.Args[0], "-test.run=^TestProjection$")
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

func TestProjection(t *testing.T) {
	ctx := t.Context()
	if config := os.Getenv("PROJECTION_SUBSCRIBER"); config != "" {
		var s subscriber
		check(t, json.Unmarshal([]byte(config), &s))
		check(t, projection.Subscriber().Run(ctx, runner.Config{Postgres: s.Database, JetStream: s.Broker, Generation: s.Generation, LogicalConsumer: logical, Durable: "PROJECTION_ORDERS"}))
		return
	}
	cluster := db(t)
	admin := connectAdmin(t, cluster)
	reset := func(t *testing.T) {
		t.Helper()
		_, err := admin.Exec(t.Context(), `TRUNCATE app.projection, app.inbox, app.inbox_quarantine`)
		check(t, err)
	}
	t.Run("LatestSnapshot", func(t *testing.T) {
		reset(t)
		testLatestSnapshot(t, cluster, admin)
	})
	t.Run("SnapshotAfterRestart", func(t *testing.T) {
		reset(t)
		testSnapshotAfterRestart(t, cluster, admin)
	})
}

func testSnapshotAfterRestart(t *testing.T, cluster *pgtest.Cluster, admin *pgx.Conn) {
	ctx := t.Context()
	t.Run("access", func(t *testing.T) {
		out, err := cluster.Migration(t, "..", "snapshots").CombinedOutput()
		if err != nil || string(out) != "applied=0\n" {
			t.Fatalf("repeat migration %q: %v", out, err)
		}
		inspect(t, admin, "SELECT to_regclass('app.river_job') IS NULL AND to_regrole('snapshots_app') IS NULL")
		_, err = admin.Exec(ctx, "REVOKE UPDATE (revision) ON app.projection FROM snapshots_worker")
		check(t, err)
		t.Cleanup(func() {
			_, _ = admin.Exec(context.WithoutCancel(ctx), "GRANT UPDATE (revision) ON app.projection TO snapshots_worker")
		})
		if err := cluster.Migration(t, "..", "snapshots").Run(); err == nil {
			t.Fatal("missing snapshot grant accepted")
		}
		cfg := runner.Config{Postgres: cluster.Config("snapshots_worker"), Generation: "test", LogicalConsumer: logical, Durable: "PROJECTION_ORDERS"}
		if err := projection.Subscriber().Run(ctx, cfg); !errors.Is(err, inbox.ErrAccess) {
			t.Fatalf("startup without grant = %v", err)
		}
	})
	server := broker.StartProjection(t)
	producer := connect(t, server.Config(broker.Publisher))
	stream, err := connect(t, server.Config(broker.Recovery)).JS.Stream(ctx, "ORDERS")
	check(t, err)
	s := subscriber{
		cluster.Config("snapshots_worker"), server.Config(broker.ProjectionSubscriber),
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
		ack, err := broker.Send(ctx, producer, "ORDERS", m)
		check(t, err)
		return ack.Sequence
	}
	one := message(t, entity, 1, 1)
	two := message(t, entity, 2, 7)
	kill := s.start(t)
	seq := send(two)
	waitACK(seq)
	inspect(t, admin, "SELECT revision=2 AND quantity=7 FROM app.projection WHERE entity=$1", entity)
	kill()
	predecessor := send(one)
	kill = s.start(t)
	waitACK(predecessor)
	var duplicate uint64
	eventually(t, func() bool { duplicate = send(two); return duplicate > predecessor })
	waitACK(duplicate)
	kill()
	inspect(t, admin, `SELECT revision=2 AND quantity=7 AND (SELECT count(*)=2 FROM app.inbox)
 AND (SELECT stream_sequence=$2 FROM app.inbox WHERE event_id=$3)
 AND NOT EXISTS (SELECT FROM app.inbox_quarantine) FROM app.projection WHERE entity=$1`, entity, seq, broker.ID(t, two))
}
