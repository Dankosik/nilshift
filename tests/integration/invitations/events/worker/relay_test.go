package worker_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/messaging/outbox/record"
	"example.com/backend/tests/integration/invitations/events/contract"
	"example.com/backend/tests/integration/invitations/events/worker"
)

func TestVerifiedInvitation(t *testing.T) {
	id := uuid.NewV7().String()
	msg, err := contract.EncodeCreated(id, uuid.NewV7().String(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	job := outbox.PublishEvent{Stream: contract.Stream, EventID: id, Data: msg.Data}
	pub, err := job.Open(1)
	if err != nil {
		t.Fatal(err)
	}
	verify := worker.Relay().Verify
	if err := verify(t.Context(), nil, pub); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*outbox.Publication){
		func(p *outbox.Publication) { p.Stream = "OTHER" },
		func(p *outbox.Publication) { p.Subject = "invitations.expired.v1" },
		func(p *outbox.Publication) { p.Entity = uuid.NewV7().String() },
		func(p *outbox.Publication) { p.Payload = []byte{255} },
	} {
		other := pub
		change(&other)
		if err := verify(t.Context(), nil, other); !errors.Is(err, outbox.ErrInvalid) {
			t.Errorf("accepted changed invitation: %v", err)
		}
	}
}
