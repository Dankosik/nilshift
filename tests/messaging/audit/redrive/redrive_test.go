//go:build integration

package redrive_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	consumer "example.com/backend/examples/audit"
	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/broker"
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
	cluster.Provision(t, "../../../../examples/audit", "audit", "worker")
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

func requireFailedRedrive(t *testing.T, spans []sdktrace.ReadOnlySpan) {
	t.Helper()
	for _, span := range spans {
		if span.Name() == "inbox.redrive" && span.Status().Code == codes.Error {
			return
		}
	}
	t.Fatal("failed replay missing error status on inbox.redrive")
}

func TestRedriveTraceLink(t *testing.T) {
	cluster, pool := provisionAudit(t)
	spans := oteltest.RecordSpans(t)
	ctx, first := otel.Tracer("audit").Start(t.Context(), "receive")
	d := newDelivery(t, 1, uuid.New().String())
	check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error { return inbox.CaptureTx(ctx, tx, d, inbox.Exhausted) }))
	first.End()
	var id uuid.UUID
	check(t, pool.QueryRow(t.Context(), "SELECT quarantine_id FROM app.inbox_quarantine").Scan(&id))
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("audit"))
	check(t, err)
	defer func() { check(t, admin.Close(ctx)) }()
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE='40003';
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.reject_commit()`)
	check(t, err)
	handler := consumer.Handler("audit.order_drafted")
	if err := inbox.Redrive(t.Context(), pool, id, handler); !errors.Is(err, inbox.ErrUncertain) {
		t.Fatalf("commit result = %v, want uncertain", err)
	}
	requireFailedRedrive(t, spans.Ended())
	_, err = admin.Exec(ctx, "DROP TRIGGER reject_commit ON app.audit_entry")
	check(t, err)
	spans.Reset()
	check(t, inbox.Redrive(t.Context(), pool, id, handler))
	for _, span := range spans.Ended() {
		if span.Name() != "inbox.redrive" {
			continue
		}
		if span.Status().Code == codes.Error || span.Parent().IsValid() || len(span.Links()) != 1 || span.Links()[0].SpanContext.SpanID() != first.SpanContext().SpanID() {
			t.Fatal("redrive lost original delivery link")
		}
		return
	}
	t.Fatal("missing redrive span")
}

func TestRedriveTx(t *testing.T) {
	_, pool := provisionAudit(t)
	ctx := t.Context()
	handler := consumer.Handler("audit.order_drafted")

	t.Run("capture_verified_missing_original", func(t *testing.T) {
		d := newDelivery(t, 42, uuid.New().String())
		id, err := handler.CaptureMissing(ctx, pool, d)
		check(t, err)
		again, err := handler.CaptureMissing(ctx, pool, d)
		check(t, err)
		if id == uuid.Nil() || again != id {
			t.Fatalf("case changed: %v, %v", id, again)
		}
		other := newDelivery(t, d.Sequence, uuid.New().String())
		if _, err := handler.CaptureMissing(ctx, pool, other); !errors.Is(err, inbox.ErrQuarantineMismatch) {
			t.Fatalf("different original: %v", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating' AND failure_code='missing'
			AND NOT EXISTS (SELECT FROM app.inbox WHERE event_id=$2)
			FROM app.inbox_quarantine WHERE quarantine_id=$1`, id, broker.ID(t, d.Message))
		check(t, inbox.Redrive(ctx, pool, id, handler))
		d.Sequence++
		if _, err := handler.CaptureMissing(ctx, pool, d); !errors.Is(err, inbox.ErrReceiptExists) {
			t.Fatalf("existing receipt: %v", err)
		}
		verify(t, pool, `SELECT count(*)=1 FROM app.inbox_quarantine WHERE event_id=$1`, broker.ID(t, d.Message))

		parsed, _, err := drafted.Contract.Decode(d.Message)
		check(t, err)
		conflictPayload, err := drafted.Encode(parsed.ID, time.Now(), &v1.OrderDrafted{
			DraftId: parsed.Entity, ProductId: uuid.New().String(), Quantity: new(int32(9)),
			AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(1)),
		})
		check(t, err)
		conflictDelivery := d
		conflictDelivery.Sequence = 43
		conflictDelivery.Message = conflictPayload
		if _, err := handler.CaptureMissing(ctx, pool, conflictDelivery); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("conflicting receipt: %v", err)
		}
		verify(t, pool, `SELECT count(*)=1 FROM app.inbox_quarantine WHERE event_id=$1`, parsed.ID)

		discarded := newDelivery(t, 45, uuid.New().String())
		discardedID, err := handler.CaptureMissing(ctx, pool, discarded)
		check(t, err)
		_, err = pool.Exec(ctx, `UPDATE app.inbox_quarantine SET resolution_state='resolved_discarded' WHERE quarantine_id=$1`, discardedID)
		check(t, err)
		if _, err := handler.CaptureMissing(ctx, pool, discarded); !errors.Is(err, inbox.ErrQuarantineClosed) {
			t.Fatalf("discarded case: %v", err)
		}
		verify(t, pool, `SELECT resolution_state='resolved_discarded' FROM app.inbox_quarantine WHERE quarantine_id=$1`, discardedID)
	})

	t.Run("missing_capture_preserves_original_after_decode", func(t *testing.T) {
		d := newDelivery(t, 47, uuid.New().String())
		original := bytes.Clone(d.Message.Data)
		h := inbox.Handle(d.LogicalConsumer, func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
			defer clear(m.Data)
			return drafted.Contract.Decode(m)
		}, consumer.Record)
		caseID, err := h.CaptureMissing(ctx, pool, d)
		check(t, err)
		verify(t, pool, "SELECT original_payload=$2 FROM app.inbox_quarantine WHERE quarantine_id=$1", caseID, original)
		check(t, inbox.Redrive(ctx, pool, caseID, h))
	})

	t.Run("live_decoder_cannot_substitute_identity", func(t *testing.T) {
		d := newDelivery(t, 44, uuid.New().String())
		changed := inbox.Handle(d.LogicalConsumer, func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
			id, fact, err := drafted.Contract.Decode(m)
			id.Digest = [32]byte{}
			return id, fact, err
		}, consumer.Record)
		if err := inbox.Process(ctx, pool, d, changed); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("substitution: %v", err)
		}
		verify(t, pool, `SELECT failure_code='conflict' AND NOT EXISTS (SELECT FROM app.inbox WHERE event_id=$1)
			FROM app.inbox_quarantine WHERE event_id=$1`, broker.ID(t, d.Message))
		check(t, inbox.Process(ctx, pool, d, handler))
		verify(t, pool, `SELECT count(*)=1 FROM app.audit_entry WHERE event_id=$1`, broker.ID(t, d.Message))
	})

	t.Run("failed_effect_cannot_change_quarantine_evidence", func(t *testing.T) {
		d := newDelivery(t, 46, uuid.New().String())
		original := bytes.Clone(d.Message.Data)
		failed := inbox.Handle(d.LogicalConsumer, drafted.Contract.Decode, func(_ context.Context, _ pgx.Tx, got inbox.Delivery, _ event.Identity, _ *v1.OrderDrafted) error {
			clear(got.Message.Data)
			return inbox.ErrInvalid
		})
		if err := inbox.Process(ctx, pool, d, failed); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("failed delivery = %v, want committed quarantine", err)
		}
		var caseID uuid.UUID
		var stored []byte
		check(t, pool.QueryRow(ctx, "SELECT quarantine_id, original_payload FROM app.inbox_quarantine WHERE stream_sequence=$1", d.Sequence).Scan(&caseID, &stored))
		if !bytes.Equal(stored, original) {
			t.Fatal("quarantine lost the original delivery")
		}
		check(t, inbox.Redrive(ctx, pool, caseID, handler))
	})

	t.Run("wrong_consumer_cannot_claim_an_identical_contract", func(t *testing.T) {
		d := newDelivery(t, 41, uuid.New().String())
		d.LogicalConsumer = "second.order_drafted"
		caseID := captureQuarantine(t, pool, d, inbox.Exhausted)
		if err := inbox.Redrive(ctx, pool, caseID, handler); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("wrong consumer redrive = %v", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating'
			AND NOT EXISTS (SELECT FROM app.inbox WHERE event_id=$2)
			AND NOT EXISTS (SELECT FROM app.audit_entry WHERE event_id=$2)
			FROM app.inbox_quarantine WHERE quarantine_id=$1`, caseID, broker.ID(t, d.Message))
		check(t, inbox.Redrive(ctx, pool, caseID, consumer.Handler(d.LogicalConsumer)))
	})

	t.Run("applies_quarantined_event_atomically_and_blocks_repeat", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 1, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)

		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			id, _, err := drafted.Contract.Decode(d.Message)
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

		check(t, inbox.Redrive(ctx, pool, qID, inbox.Handle("audit.order_drafted", drafted.Contract.Decode, func(_ context.Context, workTx pgx.Tx, got inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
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
			id, _, err := drafted.Contract.Decode(d.Message)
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
			if err := consumer.Handler(other.LogicalConsumer).ApplyTx(ctx, tx, other); err != nil {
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
		check(t, inbox.Redrive(ctx, pool, firstCase, inbox.Handle("audit.order_drafted", drafted.Contract.Decode, func(ctx context.Context, tx pgx.Tx, outer inbox.Delivery, id event.Identity, fact *v1.OrderDrafted) error {
			if err := inbox.RedriveTx(ctx, tx, secondCase, handler); err != nil {
				return err
			}
			return consumer.Record(ctx, tx, outer, id, fact)
		})))
		verify(t, pool, `SELECT (SELECT count(*)=2 FROM app.inbox_quarantine
			WHERE quarantine_id IN ($1,$2) AND resolution_state='resolved_redriven')
			AND (SELECT count(*)=2 FROM app.audit_entry WHERE event_id IN ($3,$4))`,
			firstCase, secondCase, broker.ID(t, first.Message), broker.ID(t, second.Message))
	})

	t.Run("panic_in_effect_rolls_back_receipt_and_keeps_case_open", func(t *testing.T) {
		d := newDelivery(t, 14, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		id, _, err := drafted.Contract.Decode(d.Message)
		check(t, err)
		const sentinel = "handler panic"
		spans := oteltest.RecordSpans(t)
		func() {
			defer func() {
				if got := recover(); got != sentinel {
					t.Fatalf("unexpected panic: %v", got)
				}
			}()
			_ = inbox.Redrive(ctx, pool, qID, inbox.Handle("audit.order_drafted", drafted.Contract.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
				panic(sentinel)
			}))
		}()
		requireFailedRedrive(t, spans.Ended())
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

	t.Run("canceled_replay", func(t *testing.T) {
		d := newDelivery(t, 501, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		recorder := oteltest.RecordSpans(t)
		for _, tc := range []struct {
			result error
			want   codes.Code
		}{
			{context.Canceled, codes.Unset},
			{errors.Join(context.Canceled, errors.New("apply failed")), codes.Error},
		} {
			recorder.Reset()
			run, cancel := context.WithCancel(ctx)
			err := inbox.Redrive(run, pool, qID, inbox.Handle(d.LogicalConsumer, drafted.Contract.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
				cancel()
				return tc.result
			}))
			cancel()
			ended := recorder.Ended()
			if !errors.Is(err, tc.result) || len(ended) != 1 || ended[0].Status().Code != tc.want {
				t.Fatalf("canceled replay = %v, want %v with status %v", err, tc.result, tc.want)
			}
		}
	})

	t.Run("rollback_on_apply_error_leaves_row_investigating", func(t *testing.T) {
		d := newDelivery(t, 2, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		sentinel := context.Canceled
		spans := oteltest.RecordSpans(t)

		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, inbox.Handle("audit.order_drafted", drafted.Contract.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
				return sentinel
			}))
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("RedriveTx apply failure = %v, want %v", err, sentinel)
		}
		requireFailedRedrive(t, spans.Ended())
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=2)`, qID)
	})

	t.Run("repeat_capture_preserves_original_and_closed_decision", func(t *testing.T) {
		d := newDelivery(t, 18, uuid.New().String())
		id := captureQuarantine(t, pool, d, inbox.Missing)
		check(t, inbox.Redrive(ctx, pool, id, handler))
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error { return inbox.CaptureTx(ctx, tx, d, inbox.Exhausted) }))
		verify(t, pool, `SELECT failure_code='missing' AND resolution_state='resolved_redriven' AND original_payload=$2
 FROM app.inbox_quarantine WHERE quarantine_id=$1`, id, d.Message.Data)
		verify(t, pool, `SELECT NOT has_column_privilege('app.inbox_quarantine','original_payload','UPDATE')
 AND NOT EXISTS (SELECT FROM information_schema.columns WHERE table_schema='app' AND table_name='inbox_quarantine'
 AND column_name IN ('last_seen_at','recovery_deadline','attempt_count','failure_class'))`)
	})
	t.Run("already_applied_event_converges_without_reapplying", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 4, draftID)
		check(t, inbox.Process(ctx, pool, d, handler))
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)

		check(t, inbox.Redrive(ctx, pool, qID, inbox.Handle("audit.order_drafted", drafted.Contract.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, *v1.OrderDrafted) error {
			return errors.New("duplicate repeated the effect")
		})))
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

		eventID := broker.ID(t, d1.Message)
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
		err := inbox.Redrive(ctx, pool, qID, inbox.Handle("audit.order_drafted", func(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
			id, p, err := drafted.Contract.Decode(m)
			if err != nil {
				return id, nil, err
			}
			m, err = drafted.Encode(id.ID, id.OccurredAt.Add(time.Second), p)
			if err != nil {
				return id, nil, err
			}
			return drafted.Contract.Decode(m)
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

func TestRedriveGrant(t *testing.T) {
	cluster, pool := provisionAudit(t)
	ctx := t.Context()
	check(t, inbox.CheckRedriveAccess(ctx, pool))
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("audit"))
	check(t, err)
	defer func() { check(t, admin.Close(ctx)) }()
	_, err = admin.Exec(ctx, "REVOKE UPDATE(resolution_state) ON app.inbox_quarantine FROM audit_worker")
	check(t, err)
	check(t, inbox.CheckInboxAccess(ctx, pool))
	d := newDelivery(t, 1, uuid.New().String())
	id := captureQuarantine(t, pool, d, inbox.Exhausted)
	if !errors.Is(inbox.CheckRedriveAccess(ctx, pool), inbox.ErrAccess) {
		t.Fatal("recovery startup missed resolution permission")
	}
	out, err := cluster.Migration(t, "../../../../examples/audit", "audit").CombinedOutput()
	if err == nil || string(out) != "migration_postconditions check=inbox cause=\"expected true\"\n" {
		t.Fatalf("release check missed resolution permission: %v %s", err, out)
	}
	_, err = admin.Exec(ctx, "GRANT UPDATE(resolution_state) ON app.inbox_quarantine TO audit_worker")
	check(t, err)
	check(t, inbox.CheckRedriveAccess(ctx, pool))
	check(t, inbox.Redrive(ctx, pool, id, consumer.Handler("audit.order_drafted")))
}
