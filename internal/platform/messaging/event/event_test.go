package event_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/messaging/event"
)

func TestValidID(t *testing.T) {
	t.Parallel()
	valid := uuid.NewV7().String()
	v4 := uuid.New().String()
	v8 := valid[:14] + "8" + valid[15:]
	wrongVariantLow := valid[:19] + "0" + valid[20:]
	wrongVariantHigh := valid[:19] + "c" + valid[20:]

	for _, tc := range []struct {
		name string
		id   string
		want bool
	}{
		{name: "uuidv7", id: valid, want: true},
		{name: "uuidv4", id: v4, want: false},
		{name: "uuidv8", id: v8, want: false},
		{name: "nil_uuid", id: uuid.Nil().String(), want: false},
		{name: "uppercase", id: "019FF8C0-7248-795E-8260-53BEC31E66A1", want: false},
		{name: "wrong_variant_low", id: wrongVariantLow, want: false},
		{name: "wrong_variant_high", id: wrongVariantHigh, want: false},
		{name: "empty", id: "", want: false},
		{name: "malformed", id: "not-a-uuid", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := event.ValidID(tc.id); got != tc.want {
				t.Fatalf("ValidID(%q) = %t, want %t", tc.id, got, tc.want)
			}
		})
	}
}

func TestSubjectValid(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		subject event.Subject
		want    bool
	}{
		{name: "versioned", subject: "orders.drafted.v1", want: true},
		{name: "single_token", subject: "orders", want: true},
		{name: "empty", subject: "", want: false},
		{name: "single_wildcard", subject: "a.*", want: false},
		{name: "multi_wildcard", subject: "a.>", want: false},
		{name: "empty_segment", subject: "a..b", want: false},
		{name: "leading_dot", subject: ".a", want: false},
		{name: "trailing_dot", subject: "a.", want: false},
		{name: "whitespace", subject: "a b", want: false},
		{name: "control_char", subject: "a\x00b", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.subject.Valid(); got != tc.want {
				t.Fatalf("Subject(%q).Valid() = %t, want %t", tc.subject, got, tc.want)
			}
		})
	}
}

func TestEvent(t *testing.T) {
	t.Parallel()
	const subject event.Subject = "orders.drafted.v1"
	const (
		id    = "019ff8c0-7248-795e-8260-53bec31e66a1"
		cause = "019ff8c0-725f-7c88-9a0f-1e886dd9ea31"
	)
	at := time.Date(2026, 12, 22, 10, 9, 8, 123456000, time.UTC)
	data := []byte{10, 1, 65}
	o := event.Occurrence{Entity: "заказ", Revision: 2, OccurredAt: at, CausationID: cause}

	m, err := subject.Encode(id, o, data)
	if err != nil {
		t.Fatal(err)
	}
	data[2] = 66

	got, p, err := subject.DecodeProto[wrapperspb.StringValue](m)
	if err != nil || p.GetValue() != "A" || got.Entity != "заказ" || got.ID != id ||
		got.CausationID != cause || got.Revision != 2 || !got.OccurredAt.Equal(at) {
		t.Fatalf("DecodeProto = (%+v, %v, %v)", got, p, err)
	}
	wantDigest := sha256.Sum256(m.Data)
	if got.Digest != wantDigest || got.DigestHex() != hex.EncodeToString(wantDigest[:]) {
		t.Fatalf("Digest = %x, want %x", got.Digest, wantDigest)
	}

	parsed, err := event.Parse(m)
	if err != nil || parsed != got {
		t.Fatalf("Parse = (%+v, %v), want %+v", parsed, err, got)
	}

	var env event.Envelope
	if err := proto.Unmarshal(m.Data, &env); err != nil || env.GetSubject() != string(subject) || !bytes.Equal(env.GetPayload(), []byte{10, 1, 65}) {
		t.Fatalf("wire envelope = (%v, %v)", &env, err)
	}

	t.Run("subject_mismatch_in_envelope_returns_invalid", func(t *testing.T) {
		t.Parallel()
		if _, err := event.Parse(event.Message{Subject: "orders.cancelled.v1", Data: m.Data}); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("Parse mismatch = %v, want ErrInvalid", err)
		}
	})

	t.Run("unexpected_subject_returns_unsupported", func(t *testing.T) {
		t.Parallel()
		if _, _, err := event.Subject("orders.other.v1").DecodeProto[wrapperspb.StringValue](m); !errors.Is(err, event.ErrUnsupported) {
			t.Fatalf("DecodeProto wrong subject = %v, want ErrUnsupported", err)
		}
	})

	t.Run("corrupt_payload_returns_invalid", func(t *testing.T) {
		t.Parallel()
		corrupt, err := subject.Encode(id, o, []byte{255})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := subject.DecodeProto[wrapperspb.StringValue](corrupt); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("DecodeProto corrupt payload = %v, want ErrInvalid", err)
		}
	})
}

func TestEncodeAndParseRejectInvalidMetadataAndPayloads(t *testing.T) {
	t.Parallel()
	const subject event.Subject = "orders.drafted.v1"
	const (
		id    = "019ff8c0-7248-795e-8260-53bec31e66a1"
		cause = "019ff8c0-725f-7c88-9a0f-1e886dd9ea31"
	)
	at := time.Date(2026, 12, 22, 10, 9, 8, 123456000, time.UTC)
	o := event.Occurrence{Entity: "order-1", Revision: 2, OccurredAt: at, CausationID: cause}

	m, err := subject.EncodeProto(id, o, wrapperspb.String("ok"))
	if err != nil {
		t.Fatal(err)
	}
	var base event.Envelope
	if err := proto.Unmarshal(m.Data, &base); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*event.Envelope)
	}{
		{name: "bad_id", mutate: func(e *event.Envelope) { e.Id = "bad" }},
		{name: "self_causation", mutate: func(e *event.Envelope) { e.CausationId = id }},
		{name: "bad_causation", mutate: func(e *event.Envelope) { e.CausationId = "bad" }},
		{name: "negative_revision", mutate: func(e *event.Envelope) { e.Revision = -1 }},
		{name: "empty_entity", mutate: func(e *event.Envelope) { e.EntityId = "" }},
		{name: "control_char_entity", mutate: func(e *event.Envelope) { e.EntityId = "bad\x00id" }},
		{name: "nil_occurred_at", mutate: func(e *event.Envelope) { e.OccurredAt = nil }},
		{name: "invalid_timestamp_nanos", mutate: func(e *event.Envelope) { e.OccurredAt.Nanos = -1 }},
		{name: "bad_subject", mutate: func(e *event.Envelope) { e.Subject = "orders.*" }},
	} {
		t.Run("wire_"+tc.name, func(t *testing.T) {
			t.Parallel()
			copyEnv := proto.CloneOf(&base)
			tc.mutate(copyEnv)
			raw, err := proto.Marshal(copyEnv)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := event.Parse(event.Message{Subject: copyEnv.GetSubject(), Data: raw}); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("Parse(%s) = %v, want ErrInvalid", tc.name, err)
			}
		})
	}

	for _, tc := range []struct {
		name    string
		subject event.Subject
		id      string
		o       event.Occurrence
	}{
		{name: "empty_subject", subject: "", id: id, o: o},
		{name: "wildcard_subject", subject: "a.*", id: id, o: o},
		{name: "zero_time", subject: subject, id: id, o: event.Occurrence{Entity: "order-1"}},
		{name: "out_of_range_time", subject: subject, id: id, o: event.Occurrence{Entity: "order-1", OccurredAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}},
	} {
		t.Run("encode_"+tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := tc.subject.Encode(tc.id, tc.o, nil); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("Encode(%s) = %v, want ErrInvalid", tc.name, err)
			}
			if _, err := tc.subject.EncodeProto(tc.id, tc.o, wrapperspb.String("ok")); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("EncodeProto(%s) = %v, want ErrInvalid", tc.name, err)
			}
		})
	}

	t.Run("encode_proto_nil_payloads", func(t *testing.T) {
		t.Parallel()
		if _, err := subject.EncodeProto(id, o, nil); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("EncodeProto(untyped nil) = %v, want ErrInvalid", err)
		}
		if _, err := subject.EncodeProto(id, o, (*wrapperspb.StringValue)(nil)); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("EncodeProto(typed nil) = %v, want ErrInvalid", err)
		}
		if _, err := subject.EncodeProto(id, o, &wrapperspb.StringValue{Value: "\xff"}); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("EncodeProto(invalid utf8) = %v, want ErrInvalid", err)
		}
		if _, err := subject.EncodeProto(id, o, &wrapperspb.StringValue{}); err != nil {
			t.Fatalf("EncodeProto(empty message) = %v, want nil", err)
		}
	})
}
