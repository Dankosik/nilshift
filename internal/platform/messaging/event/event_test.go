package event_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
)

func TestEvent(t *testing.T) {
	const subject event.Subject = "orders.drafted.v1"
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	const cause = "019ff8c0-725f-7c88-9a0f-1e886dd9ea31"
	at := time.Date(2026, 12, 22, 10, 9, 8, 123456000, time.UTC)
	data := []byte{10, 1, 65}
	o := event.Occurrence{Entity: "заказ", Revision: 2, OccurredAt: at, CausationID: cause}
	m, err := subject.Encode(id, o, data)
	if err != nil {
		t.Fatal(err)
	}
	data[2] = 66
	got, p, err := subject.DecodeProto[wrapperspb.StringValue](m)
	if err != nil || p.GetValue() != "A" || got.Entity != "заказ" || got.ID != id || got.CausationID != cause || got.Revision != 2 || !got.OccurredAt.Equal(at) {
		t.Fatalf("decoded %+v %v %v", got, p, err)
	}
	var e event.Envelope
	if err := proto.Unmarshal(m.Data, &e); err != nil || e.GetSubject() != string(subject) || !bytes.Equal(e.GetPayload(), []byte{10, 1, 65}) {
		t.Fatal(&e, err)
	}
	if _, err := event.Parse(event.Message{Subject: "orders.cancelled.v1", Data: m.Data}); !errors.Is(err, event.ErrInvalid) {
		t.Fatal(err)
	}
	if _, _, err := event.Subject("orders.other.v1").DecodeProto[wrapperspb.StringValue](m); !errors.Is(err, event.ErrUnsupported) {
		t.Fatal(err)
	}
	for _, bad := range []func(*event.Envelope){
		func(e *event.Envelope) { e.Id = "bad" }, func(e *event.Envelope) { e.CausationId = id }, func(e *event.Envelope) { e.Revision = -1 },
		func(e *event.Envelope) { e.EntityId = "" }, func(e *event.Envelope) { e.OccurredAt = nil }, func(e *event.Envelope) { e.OccurredAt.Nanos = -1 },
	} {
		x := proto.CloneOf(&e)
		bad(x)
		raw, err := proto.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := event.Parse(event.Message{Subject: m.Subject, Data: raw}); !errors.Is(err, event.ErrInvalid) {
			t.Fatal(x, err)
		}
	}
	for _, s := range []event.Subject{"", "a.*", "a..b", "a.>", ".a", "a.", "a b"} {
		if _, err := s.Encode(id, o, nil); !errors.Is(err, event.ErrInvalid) {
			t.Fatal(s, err)
		}
	}
	if _, err := subject.EncodeProto(id, o, (*wrapperspb.StringValue)(nil)); !errors.Is(err, event.ErrInvalid) {
		t.Fatal(err)
	}
}
