package event_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
)

func TestContractNormalizesOccurrenceTimeToUTC(t *testing.T) {
	t.Parallel()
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
	localID := event.Identity{Subject: "report.daily.v1", ID: id, Occurrence: o}
	_, payload, err := event.Decode(m.Data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DecodePayload(localID, payload); err != nil {
		t.Fatal(err)
	}
}

func TestContractEncodeAndDecode(t *testing.T) {
	t.Parallel()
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
		t.Fatalf("Decode = (%+v, %v, %v)", got, body, err)
	}

	t.Run("encode_rejects_invalid_and_nil_payloads", func(t *testing.T) {
		t.Parallel()
		for _, invalid := range []*wrapperspb.Int64Value{nil, {Value: -1}} {
			if _, err := c.Encode(id, o, invalid); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("Encode(%v) = %v, want ErrInvalid", invalid, err)
			}
		}
		zeroOK := event.Proto(subject, func(_ event.Occurrence, p *wrapperspb.Int64Value) bool {
			if p == nil {
				t.Error("validate called with nil payload")
			}
			return p.GetValue() >= 0
		})
		if _, err := zeroOK.Encode(id, o, &wrapperspb.Int64Value{}); err != nil {
			t.Fatalf("Encode(empty payload) = %v, want nil", err)
		}
		if _, err := zeroOK.Encode(id, o, nil); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("Encode(nil payload) = %v, want ErrInvalid", err)
		}
		textContract := event.Proto(subject, func(_ event.Occurrence, _ *wrapperspb.StringValue) bool {
			return true
		})
		if _, err := textContract.Encode(id, o, &wrapperspb.StringValue{Value: "\xff"}); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("Encode(unmarshalable payload) = %v, want ErrInvalid", err)
		}
	})

	t.Run("encode_skips_validator_on_invalid_envelope_metadata", func(t *testing.T) {
		t.Parallel()
		strictContract := event.Proto(subject, func(_ event.Occurrence, _ *wrapperspb.Int64Value) bool {
			t.Error("validate called with invalid envelope metadata")
			return true
		})
		for _, tc := range []struct {
			name string
			id   string
			o    event.Occurrence
		}{
			{name: "bad_id", id: "not-a-uuid", o: o},
			{name: "empty_entity", id: id, o: event.Occurrence{OccurredAt: o.OccurredAt}},
			{name: "negative_revision", id: id, o: event.Occurrence{Entity: "meter", Revision: -1, OccurredAt: o.OccurredAt}},
			{name: "zero_time", id: id, o: event.Occurrence{Entity: "meter"}},
			{name: "self_causation", id: id, o: event.Occurrence{Entity: "meter", OccurredAt: o.OccurredAt, CausationID: id}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				if _, err := strictContract.Encode(tc.id, tc.o, &wrapperspb.Int64Value{Value: 1}); !errors.Is(err, event.ErrInvalid) {
					t.Fatalf("Encode(%s) = %v, want ErrInvalid", tc.name, err)
				}
			})
		}
	})

	t.Run("decode_rejects_domain_and_wire_violations", func(t *testing.T) {
		t.Parallel()
		bad, err := subject.EncodeProto(id, o, &wrapperspb.Int64Value{Value: -1})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Decode(bad); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("Decode(invalid domain value) = %v, want ErrInvalid", err)
		}
		withoutCause := o
		withoutCause.CausationID = ""
		uncaused, err := subject.EncodeProto(id, withoutCause, body)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Decode(uncaused); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("Decode(missing causation) = %v, want ErrInvalid", err)
		}
		other, err := event.Subject("meter.other.v1").EncodeProto(id, o, body)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Decode(other); !errors.Is(err, event.ErrUnsupported) {
			t.Fatalf("Decode(other subject) = %v, want ErrUnsupported", err)
		}
		otherID, otherData, err := event.Decode(other.Data)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.DecodePayload(otherID, otherData); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("DecodePayload(other subject) = %v, want ErrInvalid", err)
		}
		zeroOK := event.Proto(subject, func(_ event.Occurrence, p *wrapperspb.Int64Value) bool {
			return p.GetValue() >= 0
		})
		for _, corrupt := range [][]byte{{255}, {8, 5, 255}} {
			if _, err := c.DecodePayload(got, corrupt); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("DecodePayload(%x) = %v, want ErrInvalid", corrupt, err)
			}
			if _, err := zeroOK.DecodePayload(got, corrupt); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("zeroOK.DecodePayload(%x) = %v, want ErrInvalid", corrupt, err)
			}
		}
	})

	t.Run("invalid_contract_fails_closed", func(t *testing.T) {
		t.Parallel()
		_, payloadBytes, err := event.Decode(m.Data)
		if err != nil {
			t.Fatal(err)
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
			if _, err := badContract.DecodePayload(got, payloadBytes); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("invalid contract decoded payload: %v", err)
			}
		}
	})
}
