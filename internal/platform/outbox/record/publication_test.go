package outbox_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
)

func TestPublication(t *testing.T) {
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	m, err := event.Subject("orders.drafted.v1").Encode(id, "draft", 1, time.Now(), []byte("original"))
	if err != nil {
		t.Fatal(err)
	}
	job := outbox.PublishEvent{Stream: "ORDERS", EventID: id, Data: m.Data}
	original := bytes.Clone(m.Data)
	pub, err := job.Open(42)
	if err != nil || pub.ID != id || pub.Subject != m.Subject || pub.Ref.Digest != sha256.Sum256(original) || pub.Ref.JobID != 42 || string(pub.Payload) != "original" {
		t.Fatal(pub, err)
	}
	pub.Payload[0] = 'x'
	if !bytes.Equal(job.Data, original) {
		t.Fatal("verification mutated publication")
	}
	for _, bad := range []outbox.PublishEvent{
		{Stream: "OTHER.*", EventID: id, Data: m.Data},
		{Stream: "ORDERS", EventID: id, Data: []byte{255}},
		{Stream: "ORDERS", EventID: "019ff8c0-725f-7c88-9a0f-1e886dd9ea31", Data: m.Data},
	} {
		if _, err := bad.Open(42); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatal(err)
		}
	}
}
