//go:build integration

package redrive_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func provisionAudit(t *testing.T) (*pgtest.Cluster, *pgxpool.Pool) {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../../../audit", "audit", "worker")
	pool, err := pgxpool.New(t.Context(), cluster.DSN("audit_worker"))
	check(t, err)
	t.Cleanup(pool.Close)
	return cluster, pool
}

func newDelivery(t *testing.T, seq uint64, draftID string) inbox.Delivery {
	t.Helper()
	id := uuid.NewV7()
	msg, err := drafted.Encode(id.String(), time.Now(), &v1.OrderDrafted{
		DraftId: draftID, ProductId: uuid.New().String(), Quantity: new(int32(3)),
		AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(1)),
	})
	check(t, err)
	return inbox.Delivery{
		Message:         msg,
		Stream:          drafted.Destination,
		LogicalConsumer: "audit.order_drafted",
		Generation:      "g1",
		Sequence:        seq,
	}
}

func captureQuarantine(t *testing.T, pool *pgxpool.Pool, d inbox.Delivery, reason inbox.Reason) uuid.UUID {
	t.Helper()
	ctx := t.Context()
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, reason)
	}))
	var id uuid.UUID
	check(t, pool.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_sequence=$2`, d.LogicalConsumer, d.Sequence).Scan(&id))
	return id
}

func verify(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, pool.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("assertion failed: %s", sql)
	}
}

func decodeDelivery(d inbox.Delivery) (event.Identity, *v1.OrderDrafted, error) {
	return drafted.Decode(d.Message)
}

func TestRedriveTx(t *testing.T) {
	_, pool := provisionAudit(t)
	ctx := t.Context()
	handler := consumer.Handler()

	t.Run("applies_quarantined_event_atomically_and_blocks_repeat", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 1, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)

		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			id, _, err := drafted.Decode(d.Message)
			check(t, err)
			if found, err := d.Match(ctx, tx, id); err != nil || found {
				t.Fatalf("receipt before apply = %t, %v", found, err)
			}
			if err := inbox.RedriveTx(ctx, tx, qID, handler); err != nil {
				return err
			}
			if found, err := d.Match(ctx, tx, id); err != nil || !found {
				t.Fatalf("receipt after apply = %t, %v", found, err)
			}
			return handler.ApplyTx(ctx, tx, d)
		}))
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.inbox WHERE stream_sequence=1)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)

		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, handler)
		})
		if !errors.Is(err, inbox.ErrQuarantineClosed) {
			t.Fatalf("repeat RedriveTx = %v, want ErrQuarantineClosed", err)
		}
	})

	t.Run("duplicate_application_is_independent_of_context", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 10, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)

		check(t, inbox.Redrive(ctx, pool, qID, inbox.Handle(drafted.Decode, func(_ context.Context, workTx pgx.Tx, got inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
			if err := consumer.Record(ctx, workTx, got, id, fact); err != nil {
				return err
			}
			return handler.ApplyTx(ctx, workTx, got)
		})))
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.inbox WHERE stream_sequence=10)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
	})

	t.Run("savepoint_rollback_allows_replay_of_restored_data", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 11, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			id, _, err := drafted.Decode(d.Message)
			if err != nil {
				return err
			}
			raw, err := json.Marshal(d)
			if err != nil {
				return err
			}
			var restored inbox.Delivery
			if err := json.Unmarshal(raw, &restored); err != nil {
				return err
			}
			rollback := errors.New("roll back nested effect")
			if err := pgx.BeginFunc(ctx, tx, func(sub pgx.Tx) error {
				if err := inbox.RedriveTx(ctx, sub, qID, handler); err != nil {
					return err
				}
				if found, err := restored.Match(ctx, sub, id); err != nil || !found {
					t.Fatalf("receipt in savepoint = %t, %v", found, err)
				}
				return rollback
			}); !errors.Is(err, rollback) {
				return err
			}
			other := restored
			other.LogicalConsumer = "second.order_drafted"
			if err := handler.ApplyTx(ctx, tx, other); err != nil {
				return err
			}
			if found, err := restored.Match(ctx, tx, id); err != nil || found {
				t.Fatalf("receipt before applying restored data = %t, %v", found, err)
			}
			if err := handler.ApplyTx(ctx, tx, restored); err != nil {
				return err
			}
			if found, err := d.Match(ctx, tx, id); err != nil || !found {
				t.Fatalf("receipt after applying restored data = %t, %v", found, err)
			}
			return inbox.RedriveTx(ctx, tx, qID, handler)
		}))
		verify(t, pool, `SELECT (SELECT count(*)=2 FROM app.inbox WHERE stream_sequence=11)
			AND (SELECT count(*)=2 FROM app.audit_entry WHERE draft_id=$1)`, draftID)
	})

	t.Run("nested_redrive_checks_each_receipt_independently", func(t *testing.T) {
		first := newDelivery(t, 12, uuid.New().String())
		second := newDelivery(t, 13, uuid.New().String())
		firstCase := captureQuarantine(t, pool, first, inbox.Exhausted)
		secondCase := captureQuarantine(t, pool, second, inbox.Missing)
		check(t, inbox.Redrive(ctx, pool, firstCase, inbox.Handle(drafted.Decode, func(ctx context.Context, tx pgx.Tx, outer inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
			if err := inbox.RedriveTx(ctx, tx, secondCase, handler); err != nil {
				return err
			}
			return consumer.Record(ctx, tx, outer, id, fact)
		})))
		verify(t, pool, `SELECT (SELECT count(*)=2 FROM app.inbox_quarantine
			WHERE quarantine_id IN ($1,$2) AND resolution_state='resolved_redriven')
			AND (SELECT count(*)=2 FROM app.audit_entry WHERE event_id IN ($3,$4))`,
			firstCase, secondCase, first.Message.Header["ce-id"][0], second.Message.Header["ce-id"][0])
	})

	t.Run("panic_in_effect_rolls_back_receipt_and_keeps_case_open", func(t *testing.T) {
		d := newDelivery(t, 14, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		id, _, err := drafted.Decode(d.Message)
		check(t, err)
		const sentinel = "handler panic"
		func() {
			defer func() {
				if got := recover(); got != sentinel {
					t.Fatalf("unexpected panic: %v", got)
				}
			}()
			_ = inbox.Redrive(ctx, pool, qID, inbox.Handle(drafted.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
				panic(sentinel)
			}))
		}()
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=14)`, qID)
		check(t, inbox.Redrive(ctx, pool, qID, handler))
		verify(t, pool, `SELECT count(*)=1 FROM app.audit_entry WHERE event_id=$1`, id.ID)
	})

	t.Run("redrive_does_not_require_a_comparable_transaction", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 15, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			wrapped := struct {
				pgx.Tx
				tags []string
			}{tx, []string{"audit"}}
			if err := inbox.RedriveTx(ctx, wrapped, qID, handler); err != nil {
				return err
			}
			return handler.ApplyTx(ctx, wrapped, d)
		}))
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
	})

	t.Run("another_consumers_receipt_cannot_close_the_case", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 16, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		staged := inbox.HandleStaged(decodeDelivery, func(_ context.Context, _ pgx.Tx, got inbox.Delivery, _ event.Identity, _ *v1.OrderDrafted) (inbox.Delivery, bool, error) {
			got.LogicalConsumer = "second.order_drafted"
			return got, true, nil
		}, consumer.Record)
		if err := inbox.Redrive(ctx, pool, qID, staged); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("redrive with another consumer = %v, want ErrConflict", err)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=16)
			AND NOT EXISTS (SELECT FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
	})

	t.Run("staging_cannot_substitute_another_event", func(t *testing.T) {
		d := newDelivery(t, 18, uuid.New().String())
		other := newDelivery(t, 19, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Missing)
		staged := inbox.HandleStaged(decodeDelivery, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) (inbox.Delivery, bool, error) {
			return other, true, nil
		}, consumer.Record)
		if err := inbox.Redrive(ctx, pool, qID, staged); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("redrive with another event = %v, want ErrConflict", err)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence IN (18,19))`, qID)
	})

	t.Run("ready_stage_cannot_repeat_the_effect", func(t *testing.T) {
		d := newDelivery(t, 20, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		calls := 0
		staged := inbox.HandleStaged(decodeDelivery, func(_ context.Context, _ pgx.Tx, d inbox.Delivery, _ event.Identity, _ *v1.OrderDrafted) (inbox.Delivery, bool, error) {
			return d, true, nil
		}, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
			calls++
			return consumer.Record(ctx, tx, d, id, fact)
		})
		check(t, inbox.Redrive(ctx, pool, qID, staged))
		check(t, inbox.Process(ctx, pool, d, staged))
		if calls != 1 {
			t.Fatalf("effect ran %d times, want one", calls)
		}
	})

	t.Run("rollback_on_apply_error_leaves_row_investigating", func(t *testing.T) {
		d := newDelivery(t, 2, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		sentinel := errors.New("apply failed")

		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, inbox.Handle(drafted.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
				return sentinel
			}))
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("RedriveTx apply failure = %v, want %v", err, sentinel)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=2)`, qID)
	})

	t.Run("handler_success_without_a_receipt_leaves_the_case_open", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 3, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Missing)
		pending := inbox.HandleStaged(decodeDelivery, func(_ context.Context, _ pgx.Tx, d inbox.Delivery, _ event.Identity, _ *v1.OrderDrafted) (inbox.Delivery, bool, error) {
			return d, false, nil
		}, consumer.Record)
		err := inbox.Redrive(ctx, pool, qID, pending)
		if !errors.Is(err, inbox.ErrNotApplied) {
			t.Fatalf("redrive without an applied receipt = %v, want ErrNotApplied", err)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=3)
			AND NOT EXISTS (SELECT FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
		check(t, inbox.Redrive(ctx, pool, qID, handler))
		verify(t, pool, `SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$1`, draftID)
	})

	t.Run("already_applied_event_converges_without_reapplying", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 4, draftID)
		check(t, inbox.Process(ctx, pool, d, handler))
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)

		called := false
		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, inbox.Handle(func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
				called = true
				return drafted.Decode(m)
			}, consumer.Record))
		}))
		if called {
			t.Fatal("apply was invoked for an already-applied event")
		}
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
	})

	for _, tc := range []struct {
		name   string
		seq    uint64
		finish func(pgx.Tx, context.Context) error
	}{
		{"skips_effect_after_inflight_commit", 8, pgx.Tx.Commit},
		{"applies_effect_after_inflight_rollback", 17, pgx.Tx.Rollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			draftID := uuid.New().String()
			d := newDelivery(t, tc.seq, draftID)
			qID := captureQuarantine(t, pool, d, inbox.Exhausted)
			winner, err := pool.Begin(ctx)
			check(t, err)
			var wg sync.WaitGroup
			defer func() {
				_ = postgres.Rollback(ctx, winner)
				wg.Wait()
			}()
			check(t, handler.ApplyTx(ctx, winner, d))
			result := make(chan error, 1)
			wg.Go(func() {
				result <- inbox.Redrive(ctx, pool, qID, handler)
			})
			observer, err := pool.Acquire(ctx)
			check(t, err)
			defer observer.Release()
			pgtest.AwaitSQL(t, observer.Conn(), 3*time.Second, 5*time.Millisecond,
				`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`, winner.Conn().PgConn().PID())
			check(t, tc.finish(winner, ctx))
			check(t, <-result)
			verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
		})
	}

	t.Run("conflicting_inbox_row_refused_and_rolls_back", func(t *testing.T) {
		d1 := newDelivery(t, 5, uuid.New().String())
		check(t, inbox.Process(ctx, pool, d1, handler))

		eventID := d1.Message.Header["ce-id"][0]
		conflictMsg, err := drafted.Encode(eventID, time.Now(), &v1.OrderDrafted{
			DraftId: uuid.New().String(), ProductId: uuid.New().String(), Quantity: new(int32(9)),
			AmountMinor: new(int64(900)), Currency: "USD", OfferRevision: new(int64(2)),
		})
		check(t, err)
		dConflict := inbox.Delivery{
			Message:         conflictMsg,
			Stream:          drafted.Destination,
			LogicalConsumer: "audit.order_drafted",
			Generation:      "g1",
			Sequence:        6,
		}
		qID := captureQuarantine(t, pool, dConflict, inbox.Conflict)

		err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, handler)
		})
		if !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("conflicting RedriveTx = %v, want ErrConflict", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1`, qID)
	})

	t.Run("changed_identity_inside_redrive_rolls_back", func(t *testing.T) {
		d := newDelivery(t, 9, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		err := inbox.Redrive(ctx, pool, qID, inbox.Handle(func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
			m.Header["ce-time"] = []string{"2024-01-02T03:04:05.123456Z"}
			return drafted.Decode(m)
		}, consumer.Record))
		if !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("changed event = %v, want ErrConflict", err)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=9)`, qID)
	})

	t.Run("missing_and_discarded_cases_rejected", func(t *testing.T) {
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, uuid.NewV7(), handler)
		})
		if !errors.Is(err, inbox.ErrQuarantineNotFound) {
			t.Fatalf("missing ID RedriveTx = %v, want ErrQuarantineNotFound", err)
		}

		d := newDelivery(t, 7, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Invalid)
		_, err = pool.Exec(ctx, "UPDATE app.inbox_quarantine SET resolution_state='resolved_discarded' WHERE quarantine_id=$1", qID)
		check(t, err)
		err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, handler)
		})
		if !errors.Is(err, inbox.ErrQuarantineClosed) {
			t.Fatalf("discarded case RedriveTx = %v, want ErrQuarantineClosed", err)
		}
	})
}
