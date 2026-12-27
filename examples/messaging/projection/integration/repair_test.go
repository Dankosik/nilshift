//go:build integration

package projection_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestOrderedEffectOnlyAfterPredecessor(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "projection", "worker")
	schema := func(name string) *fstest.MapFile {
		data, err := os.ReadFile("../../../../internal/platform/inbox/consume/" + name + ".sql")
		check(t, err)
		return &fstest.MapFile{Data: data}
	}
	files := fstest.MapFS{
		"00001_inbox.sql": schema("schema"),
		"00002_positions.sql": {Data: []byte(`-- +goose Up
		CREATE VIEW app.inbox_positions AS SELECT logical_consumer,ce_subject AS entity,max(ce_entityrevision) AS revision
			FROM app.inbox GROUP BY logical_consumer,ce_subject;
		GRANT SELECT ON app.inbox_positions TO projection_worker;
		CREATE TABLE app.effects (seq bigint NOT NULL);
		GRANT INSERT ON app.effects TO projection_worker;`)},
		"00003_ordered.sql": schema("ordered"),
	}
	_, err := migrate.Run(ctx, migrate.WithInboxVerification(migrate.Options{
		Owner: "projection", Roles: []string{"worker"},
		Config: cluster.Config("projection_migrator"), Base: migrate.Input{FS: files},
		SchemaVerifySQL: []string{inboxmigrate.VerifyOrderedSQL},
	}))
	check(t, err)
	start, cancel := context.WithTimeout(ctx, 5*time.Second)
	pool, err := postgres.NewWorkerPool(start, "projection", cluster.Config("projection_worker"))
	cancel()
	check(t, err)
	t.Cleanup(pool.Close)
	admin := connectAdmin(t, cluster)
	decode := func(d inbox.Delivery) (event.Identity, int64, error) {
		id, err := event.Parse(d.Message)
		return id, id.Revision, err
	}
	write := func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, _ event.Identity, _ int64) error {
		_, err := tx.Exec(ctx, "INSERT INTO app.effects VALUES ($1)", d.Sequence)
		return err
	}
	ordered := inbox.HandleOrdered(decode, write)
	check(t, ordered.CheckOrderedAccess(ctx, pool))
	d := inbox.Delivery{Message: message(t, entity, 2, 2), LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	check(t, inbox.Process(ctx, pool, d, ordered))
	d.Sequence = 2
	check(t, inbox.Process(ctx, pool, d, ordered))
	var writes int
	check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.effects").Scan(&writes))
	if writes != 0 {
		t.Fatalf("committed %d writes while waiting for predecessor", writes)
	}
	inspect(t, cluster, `SELECT (SELECT count(*)=1 FROM app.inbox_revisions WHERE status='pending')
		AND NOT EXISTS (SELECT FROM app.inbox)`)
	check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
	}))
	var caseID uuid.UUID
	check(t, admin.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine").Scan(&caseID))
	if err := inbox.Redrive(ctx, pool, caseID, ordered); !errors.Is(err, inbox.ErrNotApplied) {
		t.Fatalf("pending redrive = %v, want ErrNotApplied", err)
	}
	first := d
	first.Sequence, first.Message = 3, message(t, entity, 1, 1)
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.suppress() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RETURN OLD; END $$;
		CREATE TRIGGER suppress BEFORE UPDATE ON app.inbox_history FOR EACH ROW EXECUTE FUNCTION app.suppress()`)
	check(t, err)
	err = inbox.Transact(ctx, pool, func(tx pgx.Tx) error { return ordered.ApplyTx(ctx, tx, first) })
	if !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("suppressed journal completion = %v", err)
	}
	inspect(t, cluster, `SELECT NOT EXISTS(TABLE app.effects) AND NOT EXISTS(TABLE app.inbox)`)
	_, err = admin.Exec(ctx, "DROP TRIGGER suppress ON app.inbox_history")
	check(t, err)
	check(t, inbox.Process(ctx, pool, first, ordered))
	winner, err := pool.Begin(ctx)
	check(t, err)
	var wg sync.WaitGroup
	defer func() {
		_ = postgres.Rollback(ctx, winner)
		wg.Wait()
	}()
	check(t, ordered.ApplyTx(ctx, winner, d))
	result := make(chan error, 1)
	wg.Go(func() { result <- inbox.Redrive(ctx, pool, caseID, ordered) })
	pgtest.AwaitSQL(t, admin, 3*time.Second, 5*time.Millisecond,
		`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`, winner.Conn().PgConn().PID())
	check(t, winner.Commit(ctx))
	check(t, <-result)
	check(t, inbox.Process(ctx, pool, d, ordered))
	inspect(t, cluster, `SELECT (SELECT count(*)=2 AND min(seq)=1 AND max(seq)=3 FROM app.effects)
		AND (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine)
		AND to_regclass('app.river_job') IS NULL AND (SELECT count(*)=2 FROM app.inbox) AND (SELECT count(*)=2 AND bool_and(status='applied') FROM app.inbox_revisions)`)
}

func TestRedriveRetainedProjectionChange(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, handler := worker(t, cluster.Config("projection_worker"))
	d := inbox.Delivery{Message: message(t, entity, 2, 2), LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	check(t, inbox.Process(ctx, pool, d, handler))
	d.Sequence = 2
	check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
	}))
	var caseID uuid.UUID
	check(t, pool.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine").Scan(&caseID))
	if err := inbox.Redrive(ctx, pool, caseID, handler); !errors.Is(err, inbox.ErrNotApplied) {
		t.Fatalf("redrive without predecessor = %v, want pending", err)
	}
	inspect(t, cluster, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine)
		AND NOT EXISTS (SELECT FROM app.inbox)
		AND NOT EXISTS (SELECT FROM app.river_job)
		AND (SELECT count(*)=1 FROM app.pending_event)`)
	d.Message, d.Sequence = message(t, entity, 1, 1), 3
	check(t, inbox.Process(ctx, pool, d, handler))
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
			if err := inbox.RedriveTx(ctx, tx, caseID, handler); !errors.Is(err, inbox.ErrConflict) {
				t.Fatalf("redrive with substituted %s = %v, want conflict", field, err)
			}
		})
	}
	check(t, inbox.Redrive(ctx, pool, caseID, handler))
	inspect(t, cluster, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine)
		AND (SELECT count(*)=2 FROM app.inbox)
		AND (SELECT stream_sequence=1 FROM app.inbox WHERE ce_entityrevision=2)
		AND (SELECT revision=2 FROM app.projection)
		AND (SELECT count(*)=2 FROM app.river_job)
		AND NOT EXISTS (SELECT FROM app.pending_event)`)
	check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
	}))
	check(t, pool.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine WHERE resolution_state='investigating'").Scan(&caseID))
	for _, change := range []string{
		"DELETE FROM app.river_job",
		"UPDATE app.river_job SET args=args || '{\"destination\":\"OTHER\"}'::jsonb",
		"DELETE FROM app.projection",
	} {
		tx, err := admin.Begin(ctx)
		check(t, err)
		_, err = tx.Exec(ctx, change)
		check(t, err)
		err = inbox.RedriveTx(ctx, tx, caseID, handler)
		var open bool
		check(t, tx.QueryRow(ctx, "SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1", caseID).Scan(&open))
		check(t, tx.Rollback(ctx))
		if err == nil || !open {
			t.Fatalf("redrive after %q = %v, open=%t", change, err, open)
		}
	}
	check(t, inbox.Redrive(ctx, pool, caseID, handler))
	inspect(t, cluster, `SELECT (SELECT bool_and(resolution_state='resolved_redriven') FROM app.inbox_quarantine)
		AND (SELECT count(*)=2 FROM app.river_job)`)
	tx, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	check(t, handler.ApplyTx(ctx, tx, d))
	_, err = tx.Exec(ctx, "DELETE FROM app.inbox WHERE ce_entityrevision=1")
	check(t, err)
	if err := handler.ApplyTx(ctx, tx, d); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("applied revision without receipt = %v, want conflict", err)
	}
}

func TestProjectionRepairEvidence(t *testing.T) {
	cluster := db(t)
	pool, handler := worker(t, cluster.Config("projection_worker"))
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
		{"wrong_generation", "{Generation}", `"old"`, ""},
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
				check(t, inbox.Process(ctx, pool, d, handler))
			}
			var retained []byte
			check(t, admin.QueryRow(ctx, `UPDATE app.projection_changes SET
				delivery=jsonb_set(delivery,$1::text::text[],$2::jsonb), received_at='epoch'
				WHERE logical_consumer=$3 AND event_id=$4 RETURNING delivery`,
				tc.path, tc.value, consumer, event.ExtractID(bad)).Scan(&retained))
			d.Message, d.Sequence = bad, 6
			err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return handler.ApplyTx(ctx, tx, d) })
			if !errors.Is(err, inbox.ErrConflict) {
				t.Fatalf("replayed against inconsistent journal: %v", err)
			}
			if tc.reason == "conflict" {
				d.Sequence = 1
				if err := inbox.Process(ctx, pool, d, handler); !errors.Is(err, inbox.ErrQuarantined) {
					t.Fatalf("original delivery not quarantined: %v", err)
				}
			}
			var logs probe.SyncBuffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			defer slog.SetDefault(previous)
			for i, want := range []bool{true, true, false} {
				if got, err := reconciler(pool, handler, consumer).Repair(ctx); err != nil || got != want {
					t.Fatalf("repair %d: progress=%v err=%v, want progress=%v", i, got, err, want)
				}
			}
			var conflict struct {
				Message    string `json:"msg"`
				Level      string `json:"level"`
				Consumer   string `json:"logical_consumer"`
				EventID    string `json:"event_id"`
				Stream     string `json:"stream"`
				Generation string `json:"stream_generation"`
			}
			check(t, json.Unmarshal([]byte(logs.String()), &conflict))
			if conflict.Message != "inbox_revision_conflict" || conflict.Level != "ERROR" ||
				conflict.Consumer != consumer || conflict.EventID != event.ExtractID(bad) ||
				conflict.Stream != d.Stream || conflict.Generation != d.Generation {
				t.Fatalf("repair conflict diagnostic = %+v", conflict)
			}
			d.Message, d.Sequence = good, 7
			check(t, inbox.Process(ctx, pool, d, handler))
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
	pool, handler := worker(t, gate.Config)
	second := message(t, entity, 2, 2)
	for i, m := range []event.Message{second, message(t, entity, 3, 3), message(t, entity, 1, 1)} {
		d := inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: uint64(i + 1)}
		check(t, inbox.Process(ctx, pool, d, handler))
	}
	admin := connectAdmin(t, cluster)
	_, err := admin.Exec(ctx, `CREATE FUNCTION app.hold_repair() RETURNS trigger LANGUAGE plpgsql AS $$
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
	var logs probe.SyncBuffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	wg.Go(func() { done <- reconciler(pool, handler, logical).Run(run) })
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
	var retryEventID string
	for line := range strings.Lines(logs.String()) {
		var entry struct {
			Message string `json:"msg"`
			Reason  string `json:"reason"`
			EventID string `json:"event_id"`
		}
		check(t, json.Unmarshal([]byte(line), &entry))
		if entry.Message == "inbox_repair_retry" && entry.Reason == "uncertain" {
			retryEventID = entry.EventID
			break
		}
	}
	if want := event.ExtractID(second); retryEventID != want {
		t.Fatalf("uncertain repair logged event ID %q, want %q", retryEventID, want)
	}
	_, err = admin.Exec(ctx, "REVOKE SELECT ON app.projection_changes FROM projection_worker")
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "GRANT SELECT ON app.projection_changes TO projection_worker")
	})
	fatal, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	err = reconciler(pool, handler, logical).Run(fatal)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected permission error, got %v", err)
	}
}

func TestRepairFairAcrossLockedEntities(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, h := worker(t, cluster.Config("projection_worker"))
	admin := connectAdmin(t, cluster)
	for i, m := range []event.Message{message(t, entity, 2, 2), message(t, other, 2, 2), message(t, entity, 1, 1), message(t, other, 1, 1)} {
		check(t, inbox.Process(ctx, pool, inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: uint64(i + 1)}, h))
	}
	lock, err := pool.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	_, err = lock.Exec(ctx, "SELECT FROM app.projection WHERE entity=$1 FOR UPDATE", entity)
	check(t, err)
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 2)
	var group sync.WaitGroup
	defer func() { cancel(); group.Wait() }()
	r := reconciler(pool, h, logical)
	group.Go(func() { done <- r.Run(run) })
	pgtest.AwaitSQL(t, admin, 6*time.Second, 10*time.Millisecond, `SELECT revision=2 FROM app.projection WHERE entity=$1`, other)
	inspect(t, cluster, `SELECT count(*)=1 AND bool_and(entity=$1) FROM app.pending_event`, entity)
	group.Go(func() { done <- r.Run(run) })
	check(t, lock.Rollback(ctx))
	pgtest.AwaitSQL(t, admin, 6*time.Second, 10*time.Millisecond, `SELECT revision=2 FROM app.projection WHERE entity=$1`, entity)
	cancel()
	check(t, <-done)
	check(t, <-done)
	inspect(t, cluster, `SELECT (SELECT count(*)=4 FROM app.inbox) AND (SELECT count(*)=4 FROM app.river_job)
		AND NOT EXISTS (SELECT FROM app.pending_event) AND NOT EXISTS (SELECT FROM app.inbox_quarantine)`)
}

func TestRepairConflictRequiresOriginalAndApproval(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, h := worker(t, cluster.Config("projection_worker"))
	admin := connectAdmin(t, cluster)
	d := inbox.Delivery{LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1, Message: message(t, entity, 2, 2)}
	check(t, inbox.Process(ctx, pool, d, h))
	first := d
	first.Sequence, first.Message = 2, message(t, entity, 1, 1)
	check(t, inbox.Process(ctx, pool, first, h))
	_, err := admin.Exec(ctx, "UPDATE app.projection SET quantity=2")
	check(t, err)
	changed, err := reconciler(pool, h, logical).Repair(ctx)
	check(t, err)
	if !changed {
		t.Fatal("contradictory revision still eligible")
	}
	var caseID uuid.UUID
	check(t, admin.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine").Scan(&caseID))
	if err := inbox.Redrive(ctx, pool, caseID, h); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("unapproved redrive = %v", err)
	}
	decision := inbox.ConflictApproval{Original: d, ApprovedBy: "incident-owner", Evidence: "rebuild-42"}
	repair := func() error { return inbox.RepairConflict(ctx, pool, caseID, h, decision) }
	if err := repair(); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("unrepaired cause = %v", err)
	}
	_, err = admin.Exec(ctx, "DELETE FROM app.projection")
	check(t, err)
	if err := repair(); !errors.Is(err, inbox.ErrNotApplied) {
		t.Fatalf("missing predecessor = %v", err)
	}
	_, err = admin.Exec(ctx, `INSERT INTO app.projection VALUES ($1,$2,'81254c63-9f7d-46c1-8134-479092e76ebb',1,1)`, logical, entity)
	check(t, err)
	decision.Original.Sequence++
	if err := repair(); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("substituted position = %v", err)
	}
	inspect(t, cluster, `SELECT NOT EXISTS (SELECT FROM app.inbox_conflict_repair)
		AND (SELECT status='conflict' FROM app.inbox_revisions WHERE revision=2)
		AND (SELECT resolution_state='investigating' FROM app.inbox_quarantine)`)
	decision.Original = d
	check(t, repair())
	inspect(t, cluster, `SELECT (SELECT approved_by='incident-owner' AND evidence='rebuild-42' FROM app.inbox_conflict_repair)
		AND (SELECT status='applied' FROM app.inbox_revisions WHERE revision=2)
		AND (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine)
		AND (SELECT count(*)=2 FROM app.river_job)`)
}

func TestRepairDefersToQuarantineOwner(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, h := worker(t, cluster.Config("projection_worker"))
	d := inbox.Delivery{Message: message(t, entity, 2, 2), LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	check(t, inbox.Process(ctx, pool, d, h))
	check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error { return inbox.CaptureTx(ctx, tx, d, inbox.Missing) }))
	first := d
	first.Message, first.Sequence = message(t, entity, 1, 1), 2
	check(t, inbox.Process(ctx, pool, first, h))
	tx, err := pool.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "UPDATE app.inbox_quarantine SET resolution_state='resolved_discarded'")
	check(t, err)
	r := reconciler(pool, h, logical)
	if changed, err := r.Repair(ctx); changed || err == nil {
		t.Fatalf("locked quarantine: changed=%t err=%v", changed, err)
	}
	check(t, tx.Commit(ctx))
	for _, seq := range []uint64{3, 1} {
		replay := d
		replay.Sequence = seq
		if err := inbox.Process(ctx, pool, replay, h); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("replayed discarded original at sequence %d = %v", seq, err)
		}
	}
	changed, err := r.Repair(ctx)
	check(t, err)
	if !changed {
		t.Fatal("discarded case still pending")
	}
	inspect(t, cluster, `SELECT (SELECT status='conflict' FROM app.inbox_revisions WHERE revision=2)
		AND (SELECT count(*)=1 FROM app.river_job) AND (SELECT count(*)=1 FROM app.inbox)`)
}
