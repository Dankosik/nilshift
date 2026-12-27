package event_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/event"
)

func TestTypedOccurrence(t *testing.T) {
	const subject event.Subject = "meter.reading.v1"
	c := event.Proto(subject, func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
		return o.Entity == "meter" && o.Revision == 7 && p.GetValue() > 0
	})
	id := uuid.NewV7().String()
	o := event.Occurrence{Entity: "meter", Revision: 7, OccurredAt: time.Now().UTC(), CausationID: uuid.NewV7().String()}
	m, err := c.Encode(id, o, &wrapperspb.Int64Value{Value: 5})
	if err != nil {
		t.Fatal(err)
	}
	got, body, err := c.Decode(m)
	if err != nil || got.ID != id || got.CausationID != o.CausationID || !got.OccurredAt.Equal(o.OccurredAt) || body.GetValue() != 5 {
		t.Fatal(got, body, err)
	}
	for _, invalid := range []*wrapperspb.Int64Value{nil, {Value: -1}} {
		if _, err := c.Encode(id, o, invalid); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("wrote invalid payload: %v", err)
		}
	}
	bad, err := subject.EncodeProto(id, "meter", 7, o.OccurredAt, &wrapperspb.Int64Value{Value: -1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Decode(bad); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("read invalid payload: %v", err)
	}
	var zero event.Contract[*wrapperspb.Int64Value]
	if _, err := zero.Encode(id, o, body); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("empty contract accepted", err)
	}
}
