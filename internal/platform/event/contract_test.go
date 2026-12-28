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
	cause := uuid.NewV7().String()
	c := event.Proto(subject, func(o event.Occurrence, p *wrapperspb.Int64Value) bool {
		return o.Entity == "meter" && o.Revision == 7 && o.CausationID == cause && p.GetValue() > 0
	})
	id := uuid.NewV7().String()
	o := event.Occurrence{Entity: "meter", Revision: 7, OccurredAt: time.Now().UTC(), CausationID: cause}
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
	zeroOK := event.Proto(subject, func(_ event.Occurrence, p *wrapperspb.Int64Value) bool {
		if p == nil {
			t.Error("validate called with nil payload")
		}
		return p.GetValue() >= 0
	})
	if _, err := zeroOK.Encode(id, o, &wrapperspb.Int64Value{}); err != nil {
		t.Fatalf("rejected non-nil empty payload: %v", err)
	}
	if _, err := zeroOK.Encode(id, o, nil); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("accepted nil payload: %v", err)
	}
	textContract := event.Proto(subject, func(_ event.Occurrence, _ *wrapperspb.StringValue) bool {
		return true
	})
	if _, err := textContract.Encode(id, o, &wrapperspb.StringValue{Value: "\xff"}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("accepted unmarshalable payload: %v", err)
	}
	bad, err := subject.EncodeProto(id, "meter", 7, o.OccurredAt, &wrapperspb.Int64Value{Value: -1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Decode(bad); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("read invalid payload: %v", err)
	}
	uncaused, err := subject.EncodeProto(id, "meter", 7, o.OccurredAt, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Decode(uncaused); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("read uncaused payload: %v", err)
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
	if _, err := zeroOK.DecodePayload(got, []byte{255}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("corrupt payload accepted by zero-value contract: %v", err)
	}
	if _, err := c.DecodePayload(got, []byte{8, 5, 255}); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("truncated trailing payload returned %v", err)
	}
	for _, badContract := range []event.Contract[*wrapperspb.Int64Value]{
		{},
		event.Proto[wrapperspb.Int64Value](subject, nil),
		event.Proto("meter.*", func(event.Occurrence, *wrapperspb.Int64Value) bool { return true }),
	} {
		if badContract.Valid() {
			t.Fatal("invalid contract reported valid")
		}
		if _, err := badContract.Encode(id, o, body); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("invalid contract encoded: %v", err)
		}
		if _, _, err := badContract.Decode(m); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("invalid contract decoded: %v", err)
		}
		if _, err := badContract.DecodePayload(got, otherData); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("invalid contract decoded payload: %v", err)
		}
	}
}
