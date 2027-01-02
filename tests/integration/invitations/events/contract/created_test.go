package contract_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/tests/integration/invitations/events/contract"
	v1 "example.com/backend/tests/integration/invitations/events/internal/gen/events/invitations/v1"
)

func TestCreatedContract(t *testing.T) {
	eventID := uuid.NewV7().String()
	const invID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 22, 4, 15, 30, 123456000, time.UTC)

	msg, err := contract.EncodeCreated(eventID, invID, at)
	if err != nil {
		t.Fatalf("EncodeCreated valid: %v", err)
	}
	id, fact, err := contract.DecodeCreated(msg)
	if err != nil {
		t.Fatalf("DecodeCreated valid: %v", err)
	}
	if id.ID != eventID || id.Entity != invID || id.Revision != 1 || fact.InvitationID != invID || !fact.OccurredAt.Equal(at) {
		t.Fatalf("unexpected decoded values: id=%+v fact=%+v", id, fact)
	}

	t.Run("additive_unknown_proto_field", func(t *testing.T) {
		_, withExtra, err := event.Decode(msg.Data)
		if err != nil {
			t.Fatal(err)
		}
		withExtra = protowire.AppendTag(withExtra, 99, protowire.BytesType)
		withExtra = protowire.AppendString(withExtra, "additive-v1-field")
		extended, err := contract.Created.Encode(eventID, event.Occurrence{Entity: invID, Revision: 1, OccurredAt: at}, withExtra)
		if err != nil {
			t.Fatal(err)
		}
		gotID, gotFact, err := contract.DecodeCreated(extended)
		if err != nil || gotID.ID != eventID || gotFact.InvitationID != invID || !gotFact.OccurredAt.Equal(at) {
			t.Fatalf("additive field: got (%+v, %+v, %v)", gotID, gotFact, err)
		}
	})

	t.Run("encode_rejects_invalid_invitation", func(t *testing.T) {
		if _, err := contract.EncodeCreated(eventID, "not-a-uuid", at); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("EncodeCreated(non_uuid) = %v, want event.ErrInvalid", err)
		}
	})

	payload, err := proto.Marshal(&v1.InvitationCreated{InvitationId: invID})
	if err != nil {
		t.Fatal(err)
	}
	mismatchPayload, err := proto.Marshal(&v1.InvitationCreated{InvitationId: "019ff8c0-7248-795e-8260-53bec31e66a2"})
	if err != nil {
		t.Fatal(err)
	}
	mustEncode := func(b event.Subject, o event.Occurrence, data []byte) event.Message {
		t.Helper()
		m, err := b.Encode(eventID, o, data)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}

	for _, tc := range []struct {
		name string
		msg  event.Message
		want error
	}{
		{
			name: "unsupported_type_v2",
			msg:  mustEncode(event.Subject("invitations.created.v2"), event.Occurrence{Entity: invID, Revision: 1, OccurredAt: at}, payload),
			want: event.ErrUnsupported,
		},
		{"missing_revision", mustEncode(contract.Created, event.Occurrence{Entity: invID, Revision: 0, OccurredAt: at}, payload), event.ErrInvalid},
		{"revision_2", mustEncode(contract.Created, event.Occurrence{Entity: invID, Revision: 2, OccurredAt: at}, payload), event.ErrInvalid},
		{"unexpected_causation_id", mustEncode(contract.Created, event.Occurrence{Entity: invID, Revision: 1, OccurredAt: at, CausationID: uuid.NewV7().String()}, payload), event.ErrInvalid},
		{"entity_payload_mismatch", mustEncode(contract.Created, event.Occurrence{Entity: invID, Revision: 1, OccurredAt: at}, mismatchPayload), event.ErrInvalid},
		{"corrupt_protobuf", mustEncode(contract.Created, event.Occurrence{Entity: invID, Revision: 1, OccurredAt: at}, []byte{0xff, 0xff}), event.ErrInvalid},
		{"nil_uuid", mustEncode(contract.Created, event.Occurrence{Entity: uuid.Nil().String(), Revision: 1, OccurredAt: at}, payload), event.ErrInvalid},
		{"uppercase_uuid", mustEncode(contract.Created, event.Occurrence{Entity: "019FF8C0-7248-795E-8260-53BEC31E66A1", Revision: 1, OccurredAt: at}, payload), event.ErrInvalid},
	} {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			if _, _, err := contract.DecodeCreated(tc.msg); !errors.Is(err, tc.want) {
				t.Fatalf("DecodeCreated(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}
