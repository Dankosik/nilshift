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
	"example.com/backend/internal/platform/messaging/inbox/consume"
	"example.com/backend/internal/platform/service/configerr"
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
