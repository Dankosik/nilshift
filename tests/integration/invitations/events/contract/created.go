package contract

import (
	"time"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/service/strict"
	v1 "example.com/backend/tests/integration/invitations/events/internal/gen/events/invitations/v1"
)

const Stream = "INVITATIONS"

const createdRevision = 1

const Created event.Subject = "invitations.created.v1"

var CreatedContract = event.Proto(Created, func(o event.Occurrence, p *v1.InvitationCreated) bool {
	return o.CausationID == "" && o.Revision == createdRevision && strict.ValidUUID(o.Entity) && p.GetInvitationId() == o.Entity
})

type InvitationCreated struct {
	InvitationID string
	OccurredAt   time.Time
}

func EncodeCreated(eventID, invitationID string, at time.Time) (event.Message, error) {
	return CreatedContract.Encode(eventID, event.Occurrence{Entity: invitationID, Revision: createdRevision, OccurredAt: at}, &v1.InvitationCreated{InvitationId: invitationID})
}

func DecodeCreated(msg event.Message) (event.Identity, InvitationCreated, error) {
	identity, _, err := CreatedContract.Decode(msg)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	return identity, InvitationCreated{InvitationID: identity.Entity, OccurredAt: identity.OccurredAt}, nil
}
