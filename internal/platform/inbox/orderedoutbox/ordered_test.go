package orderedoutbox_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/orderedoutbox"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/service/configerr"
)

func TestOrderedPublicationRequiresRecoveryProofAndDestination(t *testing.T) {
	binding := event.Binding{Subject: "trips.updated.v1", Source: "urn:trips", Type: "trip.updated", Schema: "urn:distance"}
	decode := func(d inbox.Delivery) (event.Identity, []byte, error) {
		id, err := event.Parse(d.Message)
		return id, d.Message.Data, err
	}
	apply := func(_ context.Context, _ pgx.Tx, _ inbox.Delivery, _ event.Identity, data []byte) ([]byte, error) {
		return data, nil
	}
	verify := func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, []byte) error { return nil }
	assertIncomplete := func(h inbox.Handler, err error) {
		t.Helper()
		if !errors.Is(err, configerr.ErrAssembly) || h.Valid() {
			t.Fatalf("incomplete publication: valid=%t err=%v", h.Valid(), err)
		}
	}
	assertIncomplete(orderedoutbox.New(nil, apply, verify, binding, "TRIPS"))
	assertIncomplete(orderedoutbox.New(decode, nil, verify, binding, "TRIPS"))
	assertIncomplete(orderedoutbox.New(decode, apply, nil, binding, "TRIPS"))
	assertIncomplete(orderedoutbox.New(decode, apply, verify, event.Binding{}, "TRIPS"))
	assertIncomplete(orderedoutbox.New(decode, apply, verify, binding, "TRIPS.*"))
	h, err := orderedoutbox.New(decode, apply, verify, binding, "TRIPS")
	if err != nil || !h.Valid() || !h.Ordered() {
		t.Fatalf("complete publication: valid=%t ordered=%t err=%v", h.Valid(), h.Ordered(), err)
	}

	msg, err := binding.Encode(uuid.NewV7().String(), "van", 1, time.Now(), []byte{8, 42})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New("TRIPS", msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := orderedoutbox.Authorizer(binding, "ELSEWHERE")(t.Context(), nil, 1, pub); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("wrong destination before data access: %v", err)
	}
	binding.Schema = "urn:weight"
	if err := orderedoutbox.Authorizer(binding, "TRIPS")(t.Context(), nil, 1, pub); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("wrong event contract before data access: %v", err)
	}
}
