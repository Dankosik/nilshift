package inbox_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestVerifyTxRejectsBeforeReceiptLookup(t *testing.T) {
	ctx := t.Context()
	subject := event.Subject("orders.created.v1")
	msg, err := subject.Encode(uuid.NewV7().String(), event.Occurrence{Entity: "order-1", OccurredAt: time.Now()}, []byte("order"))
	if err != nil {
		t.Fatal(err)
	}
	d := inbox.Delivery{Message: msg, LogicalConsumer: "audit"}
	effect := func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, []byte) error {
		t.Fatal("verification applied the effect")
		return nil
	}
	verify := func(context.Context, pgx.Tx, []byte) (bool, error) {
		t.Fatal("verification checked the effect without a receipt")
		return false, nil
	}
	h := inbox.HandleVerified("audit", subject.Decode, effect, verify)
	tx := &pgxpool.Tx{}
	for _, handler := range []inbox.Handler{{}, inbox.Handle("audit", subject.Decode, effect)} {
		if err := handler.VerifyTx(ctx, tx, d); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("missing verifier = %v", err)
		}
	}
	if err := h.VerifyTx(ctx, nil, d); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("missing transaction = %v", err)
	}
	if err := h.VerifyTx(ctx, tx, inbox.Delivery{LogicalConsumer: "other", Message: msg}); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("unbound consumer = %v", err)
	}
	if err := h.VerifyTx(ctx, tx, inbox.Delivery{LogicalConsumer: "audit"}); !errors.Is(err, inbox.ErrInvalid) {
		t.Fatalf("malformed envelope = %v", err)
	}
	wrongSubject := inbox.HandleVerified("audit", event.Subject("orders.cancelled.v1").Decode, effect, verify)
	if err := wrongSubject.VerifyTx(ctx, tx, d); !errors.Is(err, inbox.ErrIncompatible) {
		t.Fatalf("unsupported payload = %v", err)
	}
	original := bytes.Clone(msg.Data)
	substitute := inbox.HandleVerified("audit", func(m event.Message) (event.Identity, []byte, error) {
		id, payload, err := subject.Decode(m)
		clear(m.Data)
		id.Revision++
		return id, payload, err
	}, effect, verify)
	if err := substitute.VerifyTx(ctx, tx, d); !errors.Is(err, inbox.ErrConflict) || !bytes.Equal(msg.Data, original) {
		t.Fatalf("substituted identity accepted or original delivery changed: %v", err)
	}
}

func TestCaptureTxAndMatchFailClosed(t *testing.T) {
	ctx := t.Context()
	subject := event.Subject("orders.created.v1")
	msg, err := subject.Encode(uuid.NewV7().String(), event.Occurrence{Entity: "order-1", OccurredAt: time.Now()}, []byte("order"))
	if err != nil {
		t.Fatal(err)
	}
	id, err := event.Parse(msg)
	if err != nil {
		t.Fatal(err)
	}
	d := inbox.Delivery{
		LogicalConsumer: "audit",
		Stream:          "ORDERS",
		Generation:      "g1",
		Sequence:        1,
		Message:         msg,
	}

	if err := inbox.CaptureTx(ctx, nil, d, inbox.Reason("bogus")); err == nil || errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("CaptureTx(invalid reason) = %v, want invalid reason error", err)
	}
	var nilTx *pgxpool.Tx
	for _, reason := range []inbox.Reason{inbox.Invalid, inbox.Incompatible, inbox.Conflict, inbox.Exhausted, inbox.Missing} {
		for _, tx := range []pgx.Tx{nil, nilTx} {
			if err := inbox.CaptureTx(ctx, tx, d, reason); !errors.Is(err, inbox.ErrAccess) {
				t.Fatalf("CaptureTx(nil tx %T, %s) = %v, want ErrAccess", tx, reason, err)
			}
		}
	}
	var nilPool *pgxpool.Pool
	for _, db := range []inbox.RowQuerier{nil, nilPool, nilTx} {
		if found, err := d.Match(ctx, db, id); found || !errors.Is(err, inbox.ErrAccess) {
			t.Fatalf("Match(nil db %T) = (%t, %v), want (false, ErrAccess)", db, found, err)
		}
	}

	h := inbox.HandleVerified("audit", func(event.Message) (event.Identity, []byte, error) {
		t.Fatal("nil tx reached decoder")
		return event.Identity{}, nil, nil
	}, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, []byte) error {
		t.Fatal("nil tx reached effect")
		return nil
	}, func(context.Context, pgx.Tx, []byte) (bool, error) {
		t.Fatal("nil tx reached verifier")
		return false, nil
	})
	if err := h.ApplyTx(ctx, nilTx, d); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("ApplyTx(typed nil tx) = %v, want ErrAccess", err)
	}
	if err := h.VerifyTx(ctx, nilTx, d); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("VerifyTx(typed nil tx) = %v, want ErrAccess", err)
	}
	spans := oteltest.RecordSpans(t)
	if err := inbox.RedriveTx(ctx, nilTx, uuid.NewV7(), h); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("RedriveTx(typed nil tx) = %v, want ErrAccess", err)
	}
	if err := inbox.RedriveTx(ctx, nil, uuid.Nil(), h); !errors.Is(err, inbox.ErrInvalid) {
		t.Fatalf("RedriveTx(nil uuid) = %v, want ErrInvalid", err)
	}
	if err := inbox.Redrive(ctx, nil, uuid.Nil(), h); !errors.Is(err, inbox.ErrInvalid) {
		t.Fatalf("Redrive(nil uuid) = %v, want ErrInvalid", err)
	}
	if err := inbox.Redrive(ctx, nil, uuid.NewV7(), inbox.Handler{}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("Redrive(invalid handler) = %v, want ErrAssembly", err)
	}
	if err := inbox.Redrive(ctx, nil, uuid.NewV7(), h); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("Redrive(nil pool) = %v, want ErrAccess", err)
	}
	if len(spans.Ended()) != 0 {
		t.Fatalf("invalid redrive arguments emitted %d spans, want 0", len(spans.Ended()))
	}
}
