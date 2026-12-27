//go:build integration

package projection_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/messaging/projection"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestOrderedEffectOnlyAfterPredecessor(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, store := worker(t, cluster.Config("projection_worker"))
	admin := connectAdmin(t, cluster)
	_, err := admin.Exec(ctx, `CREATE TABLE app.effects (seq bigint NOT NULL);
		GRANT INSERT ON app.effects TO projection_worker`)
	check(t, err)
	decode := func(d inbox.Delivery) (event.Identity, int64, error) {
		id, err := event.Parse(d.Message)
		return id, id.Revision, err
	}
	write := func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, _ event.Identity, _ int64) error {
		_, err := tx.Exec(ctx, "INSERT INTO app.effects VALUES ($1)", d.Sequence)
		return err
	}
	handler := inbox.HandleOrdered(decode, write)
	d := inbox.Delivery{Message: message(t, entity, 2, 2), LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	check(t, inbox.Process(ctx, pool, d, handler))
	d.Sequence = 2
	check(t, inbox.Process(ctx, pool, d, handler))
	var writes int
	check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.effects").Scan(&writes))
	if writes != 0 {
		t.Fatalf("committed %d writes while waiting for predecessor", writes)
	}
	inspect(t, cluster, `SELECT (SELECT count(*)=1 FROM app.pending_event)
		AND NOT EXISTS (SELECT FROM app.inbox)`)
	check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
	}))
	var caseID uuid.UUID
	check(t, admin.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine").Scan(&caseID))
	if err := inbox.Redrive(ctx, pool, caseID, handler); !errors.Is(err, inbox.ErrNotApplied) {
		t.Fatalf("pending redrive = %v, want ErrNotApplied", err)
	}
	first := d
	first.Sequence, first.Message = 3, message(t, entity, 1, 1)
	check(t, inbox.Process(ctx, pool, first, store.Handler()))
	winner, err := pool.Begin(ctx)
	check(t, err)
	var wg sync.WaitGroup
	defer func() {
		_ = postgres.Rollback(ctx, winner)
		wg.Wait()
	}()
	check(t, handler.ApplyTx(ctx, winner, d))
	result := make(chan error, 1)
	wg.Go(func() { result <- inbox.Redrive(ctx, pool, caseID, handler) })
	pgtest.AwaitSQL(t, admin, 3*time.Second, 5*time.Millisecond,
		`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`, winner.Conn().PgConn().PID())
	check(t, winner.Commit(ctx))
	check(t, <-result)
	check(t, inbox.Process(ctx, pool, d, handler))
	inspect(t, cluster, `SELECT (SELECT count(*)=1 AND min(seq)=1 FROM app.effects)
		AND (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine)
		AND (SELECT count(*)=2 FROM app.inbox)`)
}

func TestRedriveRetainedProjectionChange(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, store := worker(t, cluster.Config("projection_worker"))
	d := inbox.Delivery{Message: message(t, entity, 2, 2), LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	check(t, inbox.Process(ctx, pool, d, store.Handler()))
	d.Sequence = 2
	check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
	}))
	var caseID uuid.UUID
	check(t, pool.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine").Scan(&caseID))
	if err := store.Redrive(ctx, caseID); !errors.Is(err, projection.ErrPending) {
		t.Fatalf("redrive without predecessor = %v, want pending", err)
	}
	inspect(t, cluster, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine)
		AND NOT EXISTS (SELECT FROM app.inbox)
		AND NOT EXISTS (SELECT FROM app.river_job)
		AND (SELECT count(*)=1 FROM app.pending_event)`)
	d.Message, d.Sequence = message(t, entity, 1, 1), 3
	check(t, inbox.Process(ctx, pool, d, store.Handler()))
	admin := connectAdmin(t, cluster)
	for _, field := range []string{"consumer", "event"} {
		t.Run(field, func(t *testing.T) {
			tx, err := admin.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			var original inbox.Delivery
			check(t, tx.QueryRow(ctx, "SELECT delivery FROM app.pending_event").Scan(&original))
			if field == "consumer" {
				original.LogicalConsumer = "another.consumer"
			} else {
				original.Message = message(t, entity, 2, 4)
			}
			_, err = tx.Exec(ctx, "UPDATE app.projection_changes SET delivery=$1 WHERE revision=2", original)
			check(t, err)
			if err := inbox.RedriveTx(ctx, tx, caseID, store.Handler()); !errors.Is(err, inbox.ErrConflict) {
				t.Fatalf("redrive with substituted %s = %v, want conflict", field, err)
			}
		})
	}
	check(t, store.Redrive(ctx, caseID))
	inspect(t, cluster, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine)
		AND (SELECT count(*)=2 FROM app.inbox)
		AND (SELECT stream_sequence=1 FROM app.inbox WHERE ce_entityrevision=2)
		AND (SELECT revision=2 FROM app.projection)
		AND (SELECT count(*)=2 FROM app.river_job)
		AND NOT EXISTS (SELECT FROM app.pending_event)`)
	tx, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	check(t, store.Handler().ApplyTx(ctx, tx, d))
	_, err = tx.Exec(ctx, "DELETE FROM app.inbox WHERE ce_entityrevision=1")
	check(t, err)
	if err := store.Handler().ApplyTx(ctx, tx, d); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("applied revision without receipt = %v, want conflict", err)
	}
}

func TestProjectionRepairEvidence(t *testing.T) {
	cluster := db(t)
	pool, store := worker(t, cluster.Config("projection_worker"))
	admin := connectAdmin(t, cluster)
	changed, err := json.Marshal(message(t, entity, 2, 3).Data)
	check(t, err)
	for _, tc := range []struct {
		name, path, value, reason string
	}{
		{"payload", "{Message,Data}", `"AQ=="`, "invalid"},
		{"redelivery", "{Message,Data}", `"AQ=="`, "conflict"},
		{"changed_quantity", "{Message,Data}", string(changed), "conflict"},
		{"schema", "{Message,Header,ce-dataschema,0}", `"urn:example:orders:drafted:v2"`, "incompatible"},
		{"consumer", "{LogicalConsumer}", `"another.consumer"`, ""},
		{"revision", "{Message,Header,ce-entityrevision,0}", `"3"`, ""},
		{"generation", "{Generation}", `""`, ""},
		{"sequence", "{Sequence}", "9223372036854775808", ""},
		{"encoding", "{Message,Data}", `"!"`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			consumer := logical + "." + tc.name
			bad := message(t, entity, 2, 2)
			good := message(t, other, 2, 2)
			d := inbox.Delivery{LogicalConsumer: consumer, Stream: "ORDERS", Generation: "test"}
			for i, m := range []event.Message{bad, message(t, entity, 3, 3), good, message(t, entity, 1, 1), message(t, other, 1, 1)} {
				d.Message, d.Sequence = m, uint64(i+1)
				check(t, inbox.Process(ctx, pool, d, store.Handler()))
			}
			var retained []byte
			check(t, admin.QueryRow(ctx, `UPDATE app.projection_changes SET
				delivery=jsonb_set(delivery,$1::text::text[],$2::jsonb), received_at='epoch'
				WHERE logical_consumer=$3 AND event_id=$4 RETURNING delivery`,
				tc.path, tc.value, consumer, event.ExtractID(bad)).Scan(&retained))
			d.Message, d.Sequence = bad, 6
			err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return store.Handler().ApplyTx(ctx, tx, d) })
			if !errors.Is(err, inbox.ErrConflict) {
				t.Fatalf("replayed against inconsistent journal: %v", err)
			}
			if tc.reason == "conflict" {
				d.Sequence = 1
				if err := inbox.Process(ctx, pool, d, store.Handler()); !errors.Is(err, inbox.ErrQuarantined) {
					t.Fatalf("original delivery not quarantined: %v", err)
				}
			}
			for i, want := range []bool{true, true, false} {
				if got, err := store.Repair(ctx, consumer); err != nil || got != want {
					t.Fatalf("repair %d: progress=%v err=%v, want progress=%v", i, got, err, want)
				}
			}
			d.Message, d.Sequence = good, 7
			check(t, inbox.Process(ctx, pool, d, store.Handler()))
			inspect(t, cluster, `SELECT
				(SELECT status='conflict' AND delivery=$1::jsonb FROM app.projection_changes WHERE event_id=$2)
				AND (SELECT revision=3 FROM app.pending_event WHERE logical_consumer=$3)
				AND (SELECT revision=1 FROM app.projection WHERE logical_consumer=$3 AND entity=$4)
				AND (SELECT stream_sequence=3 FROM app.inbox WHERE event_id=$5)
				AND (SELECT count(*) FROM app.inbox WHERE logical_consumer=$3)=3
				AND (SELECT count(*) FROM app.river_job)=(SELECT count(*) FROM app.inbox)
				AND NOT EXISTS (SELECT FROM app.inbox WHERE event_id=$2)
				AND NOT EXISTS (SELECT FROM app.inbox_quarantine WHERE logical_consumer='another.consumer')`,
				retained, event.ExtractID(bad), consumer, entity, event.ExtractID(good))
			switch tc.reason {
			case "conflict":
				inspect(t, cluster, `SELECT failure_code='conflict' AND stream_sequence=1 AND attempt_count=1
					AND event_id=$2 AND original_payload=$3 FROM app.inbox_quarantine
					WHERE logical_consumer=$1`, consumer, event.ExtractID(bad), bad.Data)
			case "":
				inspect(t, cluster, `SELECT NOT EXISTS (SELECT FROM app.inbox_quarantine WHERE logical_consumer=$1)`, consumer)
			default:
				inspect(t, cluster, `SELECT failure_code=$1 AND stream='ORDERS' AND stream_generation='test'
					AND stream_sequence=1 AND event_id=$2 AND original_payload=decode($3::jsonb#>>'{Message,Data}','base64')
					FROM app.inbox_quarantine WHERE logical_consumer=$4`, tc.reason, event.ExtractID(bad), retained, consumer)
			}
		})
	}
}

func TestProjectionRepairRetry(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	gate := cluster.Gate(t, "projection_worker")
	pool, store := worker(t, gate.Config)
	for i, m := range []event.Message{message(t, entity, 2, 2), message(t, entity, 3, 3), message(t, entity, 1, 1)} {
		d := inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: uint64(i + 1)}
		check(t, inbox.Process(ctx, pool, d, store.Handler()))
	}
	server := broker.StartProjection(t)
	consumer, err := connect(t, server.Config(broker.ProjectionSubscriber)).Bind(ctx, jetstream.ConsumerSpec{Stream: "ORDERS", Durable: "PROJECTION_ORDERS", Subject: "orders.*.v1", HandlerBudget: inbox.HandlerBudget})
	check(t, err)
	admin := connectAdmin(t, cluster)
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.hold_repair() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM set_config('lock_timeout','2s',true);
			PERFORM pg_advisory_xact_lock(931);
			RETURN NEW;
		END $$;
		CREATE CONSTRAINT TRIGGER hold_repair AFTER INSERT ON app.inbox
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.ce_entityrevision=2)
		EXECUTE FUNCTION app.hold_repair();
		SELECT pg_advisory_lock(931)`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, `SELECT pg_advisory_unlock_all();
			DROP TRIGGER IF EXISTS hold_repair ON app.inbox;
			DROP FUNCTION IF EXISTS app.hold_repair()`)
	})
	lock, err := pool.Begin(ctx)
	check(t, err)
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		gate.Drop()
		_ = postgres.Rollback(ctx, lock)
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "SELECT pg_advisory_unlock_all()")
		wg.Wait()
	}()
	_, err = lock.Exec(ctx, "SELECT FROM app.projection FOR UPDATE")
	check(t, err)
	wg.Go(func() { done <- store.Run(run, consumer, logical, "test") })
	await := func(query string) {
		t.Helper()
		pgtest.AwaitSQL(t, admin, 10*time.Second, 25*time.Millisecond, query)
	}
	await(`SELECT EXISTS (SELECT FROM pg_stat_activity
		WHERE usename='projection_worker' AND state='idle' AND lower(query)='rollback')`)
	check(t, lock.Rollback(ctx))
	await(`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='projection_worker'
		AND lower(query)='commit' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	gate.Hold()
	_, err = admin.Exec(ctx, "SELECT pg_advisory_unlock(931)")
	check(t, err)
	gate.Wait(t)
	inspect(t, cluster, `SELECT revision=2 AND (SELECT count(*) FROM app.river_job)=2 FROM app.projection`)
	attempts := pool.Stat().AcquireCount()
	eventually(t, func() bool { return pool.Stat().AcquireCount() > attempts })
	gate.Release()
	await("SELECT revision=3 FROM app.projection")
	inspect(t, cluster, `SELECT NOT EXISTS (SELECT FROM app.pending_event)
		AND NOT EXISTS (SELECT FROM app.inbox_quarantine)
		AND (SELECT count(*) FROM app.inbox)=3 AND (SELECT count(*) FROM app.river_job)=3`)
	cancel()
	check(t, <-done)
	wg.Wait()
	_, err = admin.Exec(ctx, "REVOKE SELECT ON app.projection_changes FROM projection_worker")
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "GRANT SELECT ON app.projection_changes TO projection_worker")
	})
	fatal, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	err = store.Run(fatal, consumer, logical, "test")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected permission error, got %v", err)
	}
}
