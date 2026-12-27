package inboxmail_test

import (
	"errors"
	"testing"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inboxmail"
	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/service/configerr"
)

func TestSubscriptionRequiresDecoderAndIntent(t *testing.T) {
	decode := func(event.Message) (event.Identity, string, error) {
		return event.Identity{}, "", event.ErrInvalid
	}
	spec := func(string) mailenqueue.Spec { return mailenqueue.Spec{} }
	if _, err := inboxmail.New(nil, spec); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("missing decoder returned %v", err)
	}
	if _, err := inboxmail.New(decode, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("missing delivery mapping returned %v", err)
	}
	if _, err := (inboxmail.Delivery{}).Match(t.Context(), nil, inbox.Delivery{}); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("uninitialized match returned %v", err)
	}
	sub := inboxmail.Subscriber("mail", "mail-subscriber", "PARCELS", "parcels.issued.v1", func() (inboxmail.Delivery, error) {
		return inboxmail.New(decode, spec)
	})
	if h, err := sub.Apply("receipts"); err != nil || !h.Valid() {
		t.Fatalf("valid handler rejected: %v", err)
	}
	if err := sub.CheckAccess(t.Context(), nil); !errors.Is(err, inbox.ErrAccess) {
		t.Fatalf("missing database returned %v", err)
	}
}
