package resendhook_test

import (
	"bytes"
	"testing"

	"example.com/backend/examples/invitations/jobs/resendhook"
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
}
