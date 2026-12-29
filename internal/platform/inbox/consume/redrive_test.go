package inbox

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/configerr"
)

type quarantineTx struct {
	pgx.Tx
	row pgx.Row
}

func (tx quarantineTx) QueryRow(context.Context, string, ...any) pgx.Row { return tx.row }

type quarantineRow struct {
	t        *testing.T
	consumer string
	state    string
	message  event.Message
	identity event.Identity
}

func (r quarantineRow) Scan(dest ...any) error {
	setColumn(r.t, dest[0], r.consumer)
	setColumn(r.t, dest[1], "ORDERS")
	setColumn(r.t, dest[2], "g1")
	setColumn(r.t, dest[3], uint64(1))
	setColumn(r.t, dest[4], r.message.Subject)
	setColumn(r.t, dest[5], r.message.Data)
	setColumn(r.t, dest[6], r.identity.DigestHex())
	setColumn(r.t, dest[7], r.identity.ID)
	setColumn(r.t, dest[8], r.state)
	setColumn(r.t, dest[9], "")
	return nil
}

func setColumn[T any](t *testing.T, dest any, value T) {
	t.Helper()
	ptr, ok := dest.(*T)
	if !ok {
		t.Fatalf("cannot scan %T into %T", value, dest)
	}
	*ptr = value
}

func TestRedriveTxValidationAndClosedStates(t *testing.T) {
	handler := unexpectedDelivery(t, "audit")
	id := uuid.NewV7()

	if err := RedriveTx(t.Context(), quarantineTx{}, uuid.Nil(), handler); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil uuid returned %v, want ErrInvalid", err)
	}
	if err := RedriveTx(t.Context(), quarantineTx{}, id, Handler{}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil apply returned %v, want ErrAssembly", err)
	}
	if err := RedriveTx(t.Context(), nil, id, handler); !errors.Is(err, ErrAccess) {
		t.Fatalf("nil tx returned %v, want ErrAccess", err)
	}

	t.Run("not_found", func(t *testing.T) {
		tx := quarantineTx{row: missingRow{}}
		if err := RedriveTx(t.Context(), tx, id, unexpectedDelivery(t, "audit")); !errors.Is(err, ErrQuarantineNotFound) {
			t.Fatalf("missing row returned %v, want ErrQuarantineNotFound", err)
		}
	})

	for _, state := range []string{"resolved_redriven", "resolved_discarded", "unknown"} {
		t.Run("closed_"+state, func(t *testing.T) {
			tx := quarantineTx{row: quarantineRow{t: t, consumer: "audit", state: state}}
			if err := RedriveTx(t.Context(), tx, id, unexpectedDelivery(t, "audit")); !errors.Is(err, ErrQuarantineClosed) {
				t.Fatalf("closed state %s returned %v, want ErrQuarantineClosed", state, err)
			}
		})
	}

	t.Run("wrong_consumer", func(t *testing.T) {
		o := event.Occurrence{Entity: "order-1", Revision: 1, OccurredAt: time.Now().UTC()}
		msg, err := event.Subject("orders.drafted.v1").Encode(uuid.NewV7().String(), o, []byte("ok"))
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := event.Parse(msg)
		if err != nil {
			t.Fatal(err)
		}
		tx := quarantineTx{row: quarantineRow{t: t, consumer: "other.consumer", state: investigating, message: msg, identity: parsed}}
		if err := RedriveTx(t.Context(), tx, id, unexpectedDelivery(t, "audit")); !errors.Is(err, ErrConflict) {
			t.Fatalf("wrong consumer returned %v, want ErrConflict", err)
		}
	})
}

type missingRow struct{}

func (missingRow) Scan(...any) error { return pgx.ErrNoRows }
