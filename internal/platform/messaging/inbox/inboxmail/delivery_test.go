package inboxmail_test

import (
	"bytes"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/inboxmail"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/service/configerr"
)

type stubTx struct{ pgx.Tx }

func TestSubscriptionRequiresDecoderAndIntent(t *testing.T) {
	decode := func(event.Message) (event.Identity, string, error) {
		return event.Identity{}, "", event.ErrUnsupported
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
	var nilTx *pgxpool.Tx
	for _, tx := range []pgx.Tx{nil, nilTx} {
		if _, err := d.Match(t.Context(), tx, inbox.Delivery{LogicalConsumer: "receipts"}); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("nil tx (%T) match returned %v", tx, err)
		}
	}
	if _, err := d.Match(t.Context(), stubTx{}, inbox.Delivery{LogicalConsumer: "other"}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("mismatched consumer match returned %v", err)
	}
	if _, err := d.Match(t.Context(), stubTx{}, inbox.Delivery{LogicalConsumer: "receipts"}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("missing envelope returned %v, want ErrInvalid", err)
	}
	msg, err := event.Subject("parcels.issued.v2").Encode(uuid.NewV7().String(), event.Occurrence{
		Entity: "parcel-1", OccurredAt: time.Now(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if found, err := d.Match(t.Context(), stubTx{}, inbox.Delivery{LogicalConsumer: "receipts", Message: msg}); found || !errors.Is(err, event.ErrUnsupported) {
		t.Fatalf("unsupported event: found=%t err=%v", found, err)
	}
	mismatched, err := inboxmail.New("receipts", func(event.Message) (event.Identity, string, error) {
		return event.Identity{ID: uuid.NewV7().String()}, "parcel-1", nil
	}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if found, err := mismatched.Match(t.Context(), stubTx{}, inbox.Delivery{LogicalConsumer: "receipts", Message: msg}); found || !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("mismatched decoded identity: found=%t err=%v, want inbox.ErrConflict", found, err)
	}
	sub := inboxmail.Subscriber("mail", "mail-subscriber", "PARCELS", "parcels.issued.v1", func() (inboxmail.Delivery, error) {
		return inboxmail.New("receipts", decode, spec)
	})
	if h, err := sub.Apply(t.Context(), nil, runner.Config{LogicalConsumer: "receipts"}, nil); err != nil || !h.Valid() {
		t.Fatalf("valid handler rejected: %v", err)
	}
	if err := sub.CheckAccess(t.Context(), nil); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("missing database returned %v", err)
	}
	nilOpen := inboxmail.Subscriber("mail", "mail-subscriber", "PARCELS", "parcels.issued.v1", nil)
	if h, err := nilOpen.Apply(t.Context(), nil, runner.Config{LogicalConsumer: "receipts"}, nil); h.Valid() || !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil open returned (%v, %v), want ErrAssembly", h.Valid(), err)
	}
	openErr := errors.New("open failed")
	failingOpen := inboxmail.Subscriber("mail", "mail-subscriber", "PARCELS", "parcels.issued.v1", func() (inboxmail.Delivery, error) {
		return d, openErr
	})
	if h, err := failingOpen.Apply(t.Context(), nil, runner.Config{LogicalConsumer: "receipts"}, nil); h.Valid() || !errors.Is(err, openErr) {
		t.Fatalf("failing open returned valid=%t err=%v, want invalid handler and %v", h.Valid(), err, openErr)
	}

	subject := event.Subject("parcels.issued.v1")
	validMsg, err := subject.Encode(uuid.NewV7().String(), event.Occurrence{Entity: "parcel-1", OccurredAt: time.Now().UTC()}, []byte("ok"))
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Clone(validMsg.Data)
	mutating, err := inboxmail.New("receipts", func(m event.Message) (event.Identity, string, error) {
		clear(m.Data)
		return event.Identity{}, "", event.ErrInvalid
	}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mutating.Match(t.Context(), stubTx{}, inbox.Delivery{LogicalConsumer: "receipts", Message: validMsg}); !errors.Is(err, event.ErrInvalid) || !bytes.Equal(validMsg.Data, original) {
		t.Fatalf("Match allowed mutating decoder to corrupt caller bytes: err=%v mutated=%t", err, !bytes.Equal(validMsg.Data, original))
	}
}
