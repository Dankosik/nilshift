package contract

import (
	"time"

	"google.golang.org/protobuf/proto"

	v1 "example.com/backend/examples/invitations/events/internal/gen/events/invitations/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/strict"
)

const Stream = "INVITATIONS"

const createdRevision = 1

var Created = event.Subject("invitations.created.v1")

type InvitationCreated struct {
	InvitationID string
	OccurredAt   time.Time
}

func EncodeCreated(eventID, invitationID string, at time.Time) (event.Message, error) {
	if !strict.ValidUUID(invitationID) {
		return event.Message{}, event.ErrInvalid
	}
	return Created.EncodeProto(eventID, invitationID, createdRevision, at, &v1.InvitationCreated{InvitationId: invitationID})
}

func DecodeCreated(msg event.Message) (event.Identity, InvitationCreated, error) {
	identity, body, err := Created.Decode(msg)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	if err := ValidateCreated(identity, body); err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	return identity, InvitationCreated{InvitationID: identity.Entity, OccurredAt: identity.OccurredAt}, nil
}

func ValidateCreated(identity event.Identity, body []byte) error {
	var payload v1.InvitationCreated
	if identity.Subject != string(Created) || proto.Unmarshal(body, &payload) != nil || identity.CausationID != "" || identity.Revision != createdRevision || !strict.ValidUUID(identity.Entity) || payload.GetInvitationId() != identity.Entity {
		return event.ErrInvalid
	}
	return nil
}
