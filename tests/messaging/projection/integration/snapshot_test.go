//go:build integration

package projection_test

import (
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/tests/fixtures/pgtest"
)

func testLatestSnapshot(t *testing.T, cluster *pgtest.Cluster, admin *pgx.Conn) {
	ctx := t.Context()
	pool, h := worker(t, cluster.Config("snapshots_worker"))
	process := func(m event.Message, seq uint64, generation string) error {
		return inbox.Process(ctx, pool, inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: "ORDERS", Generation: generation, Sequence: seq}, h)
	}
	latest := message(t, entity, 3, 7)
	check(t, process(latest, 1, "first"))
	inspect(t, admin, "SELECT revision=3 AND quantity=7 FROM app.projection WHERE entity=$1", entity)
	check(t, process(message(t, entity, 1, 1), 2, "first"))
	check(t, process(latest, 1, "second"))
	check(t, process(message(t, entity, 3, 7), 2, "second"))
	if err := process(message(t, entity, 3, 8), 3, "second"); !errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("contradictory current revision = %v", err)
	}
	inspect(t, admin, `SELECT revision=3 AND quantity=7 AND (SELECT count(*)=3 FROM app.inbox)
 AND (SELECT count(*)=1 AND bool_and(failure_code='conflict') FROM app.inbox_quarantine)
 FROM app.projection WHERE entity=$1`, entity)
	wrongProduct := messageWithProduct(t, entity, "2d1f865a-0270-48b0-b43a-af81c8b7b9d1", 4, 15)
	if err := process(wrongProduct, 4, "second"); !errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("product changed on newer snapshot: %v", err)
	}
	inspect(t, admin, `SELECT revision=3 AND quantity=7 AND (SELECT count(*)=3 FROM app.inbox)
 AND EXISTS (SELECT FROM app.inbox_quarantine WHERE stream_sequence=4 AND failure_code='conflict')
 FROM app.projection WHERE entity=$1`, entity)
	var wg sync.WaitGroup
	failures := make(chan error, 2)
	for i, m := range []event.Message{message(t, entity, 4, 4), message(t, entity, 5, 5)} {
		wg.Go(func() { failures <- process(m, uint64(i+5), "second") })
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		check(t, err)
	}
	inspect(t, admin, "SELECT revision=5 AND quantity=5 FROM app.projection WHERE entity=$1", entity)
}
