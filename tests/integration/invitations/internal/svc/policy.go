package svc

import (
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/invitations/internal/access"
)

type Action string

const (
	CreateInvitation Action = access.CreateInvitation
	ResendInvitation Action = "invitations.resend"
	GetInvitation    Action = access.GetInvitation
)

func (a Actor) valid() bool {
	return strict.ValidUUID(a.TenantID) && strict.ValidUUID(a.PrincipalID)
}

func (a Actor) InvitationScope(action Action, key string) idempotency.Scope {
	return idempotency.Scope{
		TenantID:    a.TenantID,
		PrincipalID: a.PrincipalID,
		Operation:   string(action),
		Key:         key,
	}
}

type Membership struct {
	Active, CanInvite, CanRead bool
}

func (m Membership) Allows(action Action) bool {
	return m.Active && action.permittedBy(permissions{read: m.CanRead, create: m.CanInvite})
}

type permissions struct {
	read, create bool
}

func (a Action) requirements() permissions {
	switch a {
	case GetInvitation:
		return permissions{read: true}
	case CreateInvitation, ResendInvitation:
		return permissions{read: true, create: true}
	default:
		return permissions{}
	}
}

func (a Action) RequiredScopes() []string {
	required := a.requirements()
	var scopes []string
	if required.read {
		scopes = append(scopes, string(GetInvitation))
	}
	if required.create {
		scopes = append(scopes, string(CreateInvitation))
	}
	return scopes
}

func (a Action) permittedBy(granted permissions) bool {
	required := a.requirements()
	return (required.read || required.create) &&
		(!required.read || granted.read) && (!required.create || granted.create)
}

type InvitationAccess struct {
	TeamID, CreatedBy string
	AccessRevoked     bool
}

func (m Membership) CanReadInvitation(actor Actor, target InvitationAccess) bool {
	return m.Allows(GetInvitation) && actor.valid() &&
		actor.TenantID == target.TeamID && actor.PrincipalID == target.CreatedBy &&
		!target.AccessRevoked
}

func (m Membership) allowsInvitationAction(action Action, actor Actor, target InvitationAccess) bool {
	return m.Allows(action) && m.CanReadInvitation(actor, target)
}
