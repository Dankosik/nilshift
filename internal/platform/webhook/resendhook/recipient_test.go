package resendhook_test

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/webhook/resendhook"
)

const (
	source  = "resend:test:account:invitations"
	address = "Alex+private@example.org"
)

func recipients(t *testing.T, sourceID string, keys map[string][]byte) *resendhook.Recipients {
	t.Helper()
	r, err := resendhook.NewRecipients(sourceID, keys)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func witness(t *testing.T, r *resendhook.Recipients, addr string) resendhook.Witness {
	t.Helper()
	w, err := r.Witness(addr)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestRecipientRotation(t *testing.T) {
	old, current := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	if _, err := resendhook.NewRecipients(" "+source, map[string][]byte{"one": old}); err == nil {
		t.Fatal("accepted leading whitespace in source ID")
	}
	if _, err := resendhook.NewRecipients(source, map[string][]byte{"one\u00a0": old}); err == nil {
		t.Fatal("accepted trailing whitespace in key version")
	}
	before := recipients(t, source, map[string][]byte{"one": old})
	keys := map[string][]byte{"one": old, "two": current}
	overlap := recipients(t, source, keys)
	after := recipients(t, source, map[string][]byte{"two": current})
	other := recipients(t, "resend:test:other:invitations", keys)
	previous := witness(t, before, address)
	clear(old)
	delete(keys, "two")
	incoming := witness(t, overlap, address)
	if !overlap.Match(previous, incoming) || !after.Match(incoming, witness(t, after, address)) {
		t.Fatal("no match with a shared key")
	}
	if after.Match(previous, incoming) || overlap.Match(previous, witness(t, after, address)) ||
		overlap.Match(incoming, witness(t, other, address)) ||
		overlap.Match(incoming, witness(t, overlap, "alex+private@example.org")) ||
		overlap.Match(incoming, nil) {
		t.Fatal("match without recipient evidence")
	}
	if _, err := overlap.Witness("a@example.org,b@example.org"); err == nil {
		t.Fatal("multiple addresses accepted")
	}
	if _, err := resendhook.NewRecipients(source, nil); err == nil {
		t.Fatal("missing keys accepted")
	}
	var nilRecipients *resendhook.Recipients
	for _, r := range []*resendhook.Recipients{nilRecipients, {}} {
		if r.SourceID() != "" {
			t.Fatalf("uninitialized Recipients SourceID() = %q, want empty", r.SourceID())
		}
		if w, err := r.Witness(address); w != nil || !errors.Is(err, resendhook.ErrRecipients) {
			t.Fatalf("uninitialized Recipients Witness() = (%v, %v), want ErrRecipients", w, err)
		}
		if w, err := r.RequestWitness(mail.Message{To: address}); w != nil || !errors.Is(err, resendhook.ErrRecipients) {
			t.Fatalf("uninitialized Recipients RequestWitness() = (%v, %v), want ErrRecipients", w, err)
		}
		if r.Match(incoming, incoming) {
			t.Fatal("uninitialized Recipients matched witnesses")
		}
	}
}

func TestRequestWitnessV1MatchesSavedEvidence(t *testing.T) {
	r := recipients(t, source, map[string][]byte{"one": bytes.Repeat([]byte{1}, 32)})
	saved, err := hex.DecodeString("a358bd4d682ee29670b537a88c98df26aee88d4de0c346af4179a048d33b2ec4")
	if err != nil {
		t.Fatal(err)
	}
	msg := mail.Message{
		DeliveryID:      "43b28ffa-58bb-4432-8a58-cbb546f4e492",
		From:            "Invitations <no-reply@example.test>",
		To:              address,
		Subject:         "Приглашение 🌿",
		Text:            "café <&>\n",
		TemplateName:    "invitation",
		TemplateVersion: 7,
	}
	got, err := r.RequestWitness(msg)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Match(resendhook.Witness{"one": saved}, got) {
		t.Fatal("request no longer matches saved v1 evidence")
	}
}
