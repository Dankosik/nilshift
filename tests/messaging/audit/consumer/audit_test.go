//go:build integration

package consumer_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	consumer "example.com/backend/examples/audit"
	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const logical = "audit.order_drafted"

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

func database(t *testing.T) (*pgtest.Cluster, *pgx.Conn) {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../../../../examples/audit")
	admin, err := pgx.Connect(t.Context(), cluster.AdminDSN("audit"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		check(t, admin.Close(cleanCtx))
	})
	return cluster, admin
}

func workerPool(t *testing.T, cluster *pgtest.Cluster) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), cluster.DSN("audit_worker"))
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func delivery(t *testing.T, seq uint64) inbox.Delivery {
	t.Helper()
	id := uuid.NewV7()
	m, err := drafted.Encode(id.String(), time.Now(), &v1.OrderDrafted{
		DraftId: uuid.New().String(), ProductId: uuid.New().String(), Quantity: new(int32(3)),
		AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(7)),
	})
	check(t, err)
	return inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: drafted.Destination, Generation: "g1", Sequence: seq}
}

func expectSQL(t *testing.T, db *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), query, args...).Scan(&ok))
	if !ok {
		t.Fatal(query)
	}
}

func awaitWaiter(t *testing.T, db *pgx.Conn, lock string, timeout time.Duration) {
	t.Helper()
	pgtest.AwaitSQL(t, db, timeout, 5*time.Millisecond, `SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND locktype=$1)`, lock)
}

func resetAudit(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	_, err := admin.Exec(t.Context(), `TRUNCATE app.audit_entry, app.inbox, app.inbox_quarantine CASCADE`)
	check(t, err)
}

func TestAuditConsumer(t *testing.T) {
	cluster, admin := database(t)
	t.Run("AuditInbox", func(t *testing.T) {
		resetAudit(t, admin)
		testAuditInbox(t, cluster, workerPool(t, cluster), admin)
	})
	t.Run("PullOne", func(t *testing.T) {
		resetAudit(t, admin)
		testPullOne(t, workerPool(t, cluster), admin)
	})
	t.Run("AuditDelivery", func(t *testing.T) {
		resetAudit(t, admin)
		testAuditDelivery(t, cluster, workerPool(t, cluster), admin)
	})
	t.Run("InboxCommitSignals", func(t *testing.T) {
		resetAudit(t, admin)
		testInboxCommitSignals(t, workerPool(t, cluster), admin)
	})
	t.Run("SubscriberRunnerLifecycle", func(t *testing.T) {
		resetAudit(t, admin)
		testSubscriberRunnerLifecycle(t, cluster, admin)
	})
}

func testAuditInbox(t *testing.T, cluster *pgtest.Cluster, pool *pgxpool.Pool, admin *pgx.Conn) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var logs bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })
	winner := delivery(t, 1)
	tx, err := pool.Begin(ctx)
	check(t, err)
	var dupWG sync.WaitGroup
	defer func() {
		_ = postgres.Rollback(ctx, tx)
		dupWG.Wait()
	}()
	check(t, consumer.Handler(logical).ApplyTx(ctx, tx, winner))
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox) AND NOT EXISTS(SELECT FROM app.audit_entry)`)
	duplicate := winner
	duplicate.Generation = "g2"
	duplicate.Sequence = 2
	result := make(chan error, 1)
	dupWG.Go(func() { result <- inbox.Process(ctx, pool, duplicate, consumer.Handler(logical)) })
	awaitWaiter(t, admin, "transactionid", 3*time.Second)
	check(t, tx.Commit(ctx))
	check(t, <-result)
	dupWG.Wait()
	other := winner
	other.LogicalConsumer = "second.order_drafted"
	check(t, inbox.Process(ctx, pool, other, consumer.Handler(other.LogicalConsumer)))
	id, payload, err := drafted.Contract.Decode(winner.Message)
	check(t, err)
	var duplicates [][]string
	for line := range strings.SplitSeq(logs.String(), "\n") {
		fields := strings.Fields(line)
		if slices.Contains(fields, "msg=inbox_duplicate") {
			duplicates = append(duplicates, fields)
		}
	}
	if len(duplicates) != 1 || !slices.Contains(duplicates[0], "level=INFO") ||
		!slices.Contains(duplicates[0], "event_id="+id.ID) ||
		!slices.Contains(duplicates[0], "logical_consumer=audit.order_drafted") ||
		!slices.Contains(duplicates[0], "stream=ORDERS") || !slices.Contains(duplicates[0], "sequence=2") ||
		!slices.Contains(duplicates[0], "stream_generation=g2") {
		t.Fatalf("expected one duplicate event at generation g2 sequence 2, got %q", duplicates)
	}

	occurredAt := id.OccurredAt
	changed := winner
	changed.Sequence = 3
	payload.AmountMinor = new(int64(501))
	changed.Message, err = drafted.Encode(id.ID, occurredAt, payload)
	check(t, err)
	quarantine(t, pool, changed)
	changed = winner
	changed.Sequence = 4
	payload.AmountMinor = new(int64(500))
	changed.Message, err = drafted.Encode(id.ID, occurredAt.Add(time.Second), payload)
	check(t, err)
	quarantine(t, pool, changed)
	changed.Sequence = 5
	changed.Message, err = event.Subject("orders.drafted.v2").EncodeProto(id.ID, id.Occurrence, payload)
	check(t, err)
	quarantine(t, pool, changed)
	expectSQL(t, admin, `SELECT count(*)=2 AND bool_and(stream_sequence=1 AND payload_sha256=$1 AND entity_id=$2)
        AND (SELECT count(*)=2 AND bool_and(amount_minor=500) FROM app.audit_entry)
        AND (SELECT count(*)=2 FROM app.inbox_quarantine WHERE failure_code='conflict')
        AND (SELECT count(*)=1 FROM app.inbox_quarantine WHERE failure_code='incompatible')
        FROM app.inbox`, id.DigestHex(), id.Entity)

	invalid := delivery(t, 6)
	invalid.Message.Data = []byte{0, 255, 1, 2}

	quarantine(t, pool, invalid)
	quarantine(t, pool, invalid)
	var data []byte
	check(t, admin.QueryRow(ctx, `SELECT original_payload FROM app.inbox_quarantine
        WHERE stream_sequence=6 AND failure_code='invalid' AND event_id IS NULL`).Scan(&data))
	if !bytes.Equal(data, invalid.Message.Data) {
		t.Fatal("incomplete malformed evidence")
	}
	invalid.Message.Data = nil
	if err := inbox.Process(ctx, pool, invalid, consumer.Handler(logical)); err == nil || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatal("same coordinates accepted different evidence")
	}
	invalid.Generation = "g2"
	quarantine(t, pool, invalid)
	expectSQL(t, admin, `SELECT count(*)=2 FROM app.inbox_quarantine WHERE stream_sequence=6`)

	next := delivery(t, 7)
	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.audit_entry FROM audit_worker")
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "GRANT INSERT ON app.audit_entry TO audit_worker")
	})
	if err := inbox.Process(ctx, pool, next, consumer.Handler(logical)); err == nil || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatal("failed effect accepted")
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=7)`)
	exhausted := delivery(t, 8)
	exhausted.Final = true
	quarantine(t, pool, exhausted)
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=8)
		AND EXISTS(SELECT FROM app.inbox_quarantine WHERE stream_sequence=8
			AND failure_code='exhausted' AND original_payload=$1)`, exhausted.Message.Data)
	_, err = admin.Exec(ctx, `GRANT INSERT ON app.audit_entry TO audit_worker;
		CREATE FUNCTION app.skip_entry() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RETURN NULL; END $$;
		CREATE TRIGGER skip_entry BEFORE INSERT ON app.audit_entry
		FOR EACH ROW EXECUTE FUNCTION app.skip_entry()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "DROP TRIGGER IF EXISTS skip_entry ON app.audit_entry; DROP FUNCTION IF EXISTS app.skip_entry()")
	})
	if err := inbox.Process(ctx, pool, next, consumer.Handler(logical)); err == nil || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatal("zero-row insert counted as an applied effect")
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=7)`)
	_, err = admin.Exec(ctx, "DROP TRIGGER skip_entry ON app.audit_entry; DROP FUNCTION app.skip_entry()")
	check(t, err)
	check(t, inbox.Process(ctx, pool, next, consumer.Handler(logical)))
	expectSQL(t, admin, `SELECT count(*)=3 FROM app.audit_entry`)

	t.Run("forged_quarantine_rejected", func(t *testing.T) {
		forged := func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
			return inbox.ErrQuarantined
		}
		if err := inbox.Process(ctx, pool, delivery(t, 100), inbox.Handle(logical, drafted.Contract.Decode, forged)); err == nil || errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("Process allowed handler to forge ErrQuarantined: %v", err)
		}
		expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox_quarantine WHERE stream_sequence=100) AND NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=100)`)
	})

	t.Run("canceled_before_commit", func(t *testing.T) {
		cfg, err := pgxpool.ParseConfig(cluster.DSN("audit_worker"))
		check(t, err)
		cfg.MaxConns = 1
		single, err := pgxpool.NewWithConfig(ctx, cfg)
		check(t, err)
		defer single.Close()
		call, cancelCall := context.WithCancel(ctx)
		defer cancelCall()
		d := delivery(t, 101)
		var pid uint32
		err = inbox.Transact(call, single, func(tx pgx.Tx) error {
			pid = tx.Conn().PgConn().PID()
			if err := consumer.Handler(logical).ApplyTx(call, tx, d); err != nil {
				return err
			}
			cancelCall()
			return nil
		})
		if !errors.Is(err, context.Canceled) || !errors.Is(err, postgres.ErrCommitAborted) || single.Stat().AcquiredConns() != 0 {
			t.Fatalf("unexpected cancellation outcome %v", err)
		}
		id, _, err := drafted.Contract.Decode(d.Message)
		check(t, err)
		expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=101)
			AND NOT EXISTS(SELECT FROM app.audit_entry WHERE event_id=$1)`, id.ID)
		var nextPID uint32
		check(t, single.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&nextPID))
		if pid != nextPID {
			t.Fatal("cancellation lost the active session")
		}
		check(t, inbox.Process(ctx, single, d, consumer.Handler(logical)))
		expectSQL(t, admin, `SELECT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=101)`)
	})

	t.Run("uncertain_handler_cannot_confirm_quarantine", func(t *testing.T) {
		d := delivery(t, 102)
		d.Final = true
		handler := inbox.Handle(logical, drafted.Contract.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
			return errors.Join(inbox.ErrUncertain, inbox.ErrQuarantined)
		})
		err := inbox.Process(ctx, pool, d, handler)
		expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=102)
			AND NOT EXISTS(SELECT FROM app.inbox_quarantine WHERE stream_sequence=102)`)
		if !errors.Is(err, inbox.ErrUncertain) || errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("uncommitted delivery = %v, want only uncertainty", err)
		}
		check(t, inbox.Process(ctx, pool, d, consumer.Handler(logical)))
		expectSQL(t, admin, `SELECT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=102)`)
	})

	t.Run("commit_rejection", func(t *testing.T) {
		_, err := admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				RAISE EXCEPTION USING ERRCODE=current_setting('test.sqlstate');
			END $$;
			CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
			WHEN (current_setting('test.sqlstate', true) <> '') EXECUTE FUNCTION app.reject_commit()`)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_, _ = admin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS reject_commit ON app.audit_entry; DROP FUNCTION IF EXISTS app.reject_commit()`)
		})
		d := delivery(t, 103)
		for _, tc := range []struct {
			name      string
			code      string
			uncertain bool
			final     bool
		}{
			{name: "serialization_failure", code: pgerrcode.SerializationFailure},
			{name: "final_attempt_unknown", code: pgerrcode.TransactionResolutionUnknown, uncertain: true, final: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				attempt := d
				attempt.Final = tc.final
				calls := 0
				err := inbox.Process(ctx, pool, attempt, inbox.Handle(logical, drafted.Contract.Decode, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
					calls++
					if _, err := tx.Exec(ctx, "SELECT set_config('test.sqlstate', $1, true)", tc.code); err != nil {
						return err
					}
					return consumer.Record(ctx, tx, d, id, fact)
				}))
				pg, ok := errors.AsType[*pgconn.PgError](err)
				if calls != 1 || errors.Is(err, inbox.ErrUncertain) != tc.uncertain || errors.Is(err, postgres.ErrCommitAborted) == tc.uncertain ||
					!ok || pg.Code != tc.code {
					t.Fatalf("called %d times, commit error %v", calls, err)
				}
				expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=103)
					AND NOT EXISTS(SELECT FROM app.inbox_quarantine WHERE stream_sequence=103)`)
			})
		}
		check(t, inbox.Process(ctx, pool, d, consumer.Handler(logical)))
		expectSQL(t, admin, `SELECT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=103)`)
	})
}

func quarantine(t *testing.T, pool *pgxpool.Pool, d inbox.Delivery) {
	t.Helper()
	if err := inbox.Process(t.Context(), pool, d, consumer.Handler(logical)); !errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("want committed quarantine, got %v", err)
	}
}
