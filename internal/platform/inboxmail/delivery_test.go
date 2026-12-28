package inboxmail_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inboxmail"
	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/service/configerr"
)

type stubTx struct{ pgx.Tx }

func TestSubscriptionRequiresDecoderAndIntent(t *testing.T) {
	decode := func(event.Message) (event.Identity, string, error) {
		return event.Identity{}, "", event.ErrInvalid
	}
	spec := func(string) mailenqueue.Spec { return mailenqueue.Spec{} }
	for _, consumer := range []string{"", " ", "receipts "} {
		if _, err := inboxmail.New(consumer, decode, spec); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("invalid consumer %q returned %v", consumer, err)
		}
	}
	if _, err := inboxmail.New("receipts", nil, spec); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("missing decoder returned %v", err)
	}
	if _, err := inboxmail.New("receipts", decode, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("missing delivery mapping returned %v", err)
	}
	if _, err := (inboxmail.Delivery{}).Match(t.Context(), stubTx{}, inbox.Delivery{}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("uninitialized match returned %v", err)
	}
	d, err := inboxmail.New("receipts", decode, spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Match(t.Context(), nil, inbox.Delivery{LogicalConsumer: "receipts"}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil tx match returned %v", err)
	}
	if _, err := d.Match(t.Context(), stubTx{}, inbox.Delivery{LogicalConsumer: "other"}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("mismatched consumer match returned %v", err)
	}
	if _, err := d.Match(t.Context(), stubTx{}, inbox.Delivery{LogicalConsumer: "receipts"}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("valid match assembly returned %v, want ErrInvalid", err)
	}
	sub := inboxmail.Subscriber("mail", "mail-subscriber", "PARCELS", "parcels.issued.v1", func() (inboxmail.Delivery, error) {
		return inboxmail.New("receipts", decode, spec)
	})
	if h, err := sub.Apply("receipts"); err != nil || !h.Valid() {
		t.Fatalf("valid handler rejected: %v", err)
	}
	if err := sub.CheckAccess(t.Context(), nil); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("missing database returned %v", err)
	}
}
