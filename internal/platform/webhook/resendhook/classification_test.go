package resendhook_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/svix"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
)

func TestClassification(t *testing.T) {
	r := recipients(t, source, map[string][]byte{"one": bytes.Repeat([]byte{1}, 32)})
	e := endpoint(t, r, key)
	other := endpoint(t, recipients(t, "resend:test:other:invitations", map[string][]byte{"one": bytes.Repeat([]byte{1}, 32)}), "second secret")
	if n, err := verify(other, delivered); !errors.Is(err, svix.ErrInvalid) || n.SourceID != "" || n.EventID != "" {
		t.Fatal("cross-account trust")
	}
	data := []byte(delivered)
	n, err := other.Verify(svixtest.Headers([]byte("second secret"), "msg_123", time.Now(), data), data)
	if err != nil || n.SourceID != "resend:test:other:invitations" {
		t.Fatal("missing second account identity")
	}
	sent, err := verify(e, strings.Replace(delivered, "email.delivered", "email.sent", 1))
	if err != nil || sent.Type != "email.sent" || sent.Delivery.EmailID != emailID || sent.Delivery.DeliveryID != deliveryID ||
		!r.Match(sent.Delivery.Recipient, witness(t, r, address)) {
		t.Fatal("sent event lost the authorized recipient or identifiers")
	}
	ignored, err := verify(e, `{"type":"email.opened","data":"unrelated"}`)
	if !errors.Is(err, resendhook.ErrUnsubscribed) || ignored.Type != "email.opened" ||
		ignored.SourceID != source || ignored.EventID != "msg_123" || ignored.Delivery.Recipient != nil {
		t.Fatal("unexpected subscription decision")
	}
	for _, invalid := range []string{"{}", delivered + "{}", `{"type":" email.sent"}`, `{"type":"email.delivered","type":"email.sent"}`, `{"type":"email.sent","data":{"key":1,"key":2}}`} {
		n, err := verify(e, invalid)
		if !errors.Is(err, resendhook.ErrEnvelope) || n.SourceID != "" || n.EventID != "" {
			t.Fatal("ambiguous envelope")
		}
	}
	for _, invalid := range []string{
		strings.Replace(delivered, "email_id", "other_id", 1),
		strings.Replace(delivered, "created_at", "other_time", 1),
		strings.Replace(delivered, address, "", 1),
		strings.Replace(delivered, address, address+`","other@example.org`, 1),
		strings.Replace(delivered, `"subject":`, `"cc":["cc@example.org"],"subject":`, 1),
		strings.Replace(delivered, deliveryID, "", 1),
	} {
		n, err := verify(e, invalid)
		if !errors.Is(err, resendhook.ErrIncompatible) || n.Type != resendhook.Delivered || n.EventID != "msg_123" || n.SourceID != source || n.Delivery.Recipient != nil || strings.Contains(err.Error(), address) {
			t.Fatal("unsupported delivery mishandled")
		}
	}
}

func TestMaterialDifferences(t *testing.T) {
	r := recipients(t, source, map[string][]byte{"one": bytes.Repeat([]byte{1}, 32)})
	e := endpoint(t, r, key)
	original, err := verify(e, delivered)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []string{
		strings.Replace(delivered, emailID, "other", 1),
		strings.Replace(delivered, "12.126", "12.127", 1),
		strings.Replace(delivered, address, "other@example.org", 1),
		strings.Replace(delivered, "delivery_id", "unrelated", 1),
	} {
		other, err := verify(e, change)
		if err != nil || e.Equivalent(original.Delivery, other.Delivery) {
			t.Fatal("changed delivery accepted as equivalent")
		}
	}
}
