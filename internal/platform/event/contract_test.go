package event_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/event"
)

func TestOccurrenceUsesWireTime(t *testing.T) {
	c := event.Proto("report.daily.v1", func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
		return int64(o.OccurredAt.Day()) == p.GetValue()
	})
	id := uuid.NewV7().String()
	o := event.Occurrence{Entity: "report", OccurredAt: time.Date(2026, 1, 2, 0, 30, 0, 0, time.FixedZone("local", 3*60*60))}
	if _, err := c.Encode(id, o, &wrapperspb.Int64Value{Value: 2}); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("accepted a different reporting day than the reader")
	}
	m, err := c.Encode(id, o, &wrapperspb.Int64Value{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Decode(m); err != nil {
		t.Fatal(err)
	}
	localID := event.Identity{Subject: "report.daily.v1", ID: id, Entity: o.Entity, OccurredAt: o.OccurredAt}
	_, payload, err := event.Decode(m.Data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DecodePayload(localID, payload); err != nil {
		t.Fatal(err)
	}
}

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
	other, err := event.Subject("meter.other.v1").EncodeProto(id, "meter", 7, o.OccurredAt, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Decode(other); !errors.Is(err, event.ErrUnsupported) {
		t.Fatalf("wrong subject returned %v", err)
	}
	otherID, otherData, err := event.Decode(other.Data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DecodePayload(otherID, otherData); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("wrong payload subject returned %v", err)
	}
	if _, err := c.DecodePayload(got, []byte{255}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("corrupt payload returned %v", err)
	}
	var zero event.Contract[*wrapperspb.Int64Value]
	if _, err := zero.Encode(id, o, body); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("empty contract accepted", err)
	}
	if _, _, err := zero.Decode(m); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("empty contract decoded", err)
	}
	if _, err := zero.DecodePayload(got, otherData); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("empty contract decoded payload", err)
	}
}
