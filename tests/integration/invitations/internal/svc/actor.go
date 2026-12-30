package svc

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type Actor struct {
	TenantID, PrincipalID string
}

type Subject struct {
	Issuer, Name string
}

func (inv Invitations) Authorize(ctx context.Context, teamID string, subject Subject, action Action) (Actor, error) {
	if subject.Issuer == "" || subject.Name == "" {
		return Actor{}, ErrForbidden
	}
	accountID, err := inv.resolveAccount(ctx, subject)
	if err != nil {
		return Actor{}, err
	}
	actor := Actor{TenantID: teamID, PrincipalID: accountID}
	if !actor.valid() {
		return Actor{}, ErrForbidden
	}
	member, err := inv.ReadMembership(ctx, actor)
	if err != nil {
		return Actor{}, err
	}
	if !member.Allows(action) {
		return Actor{}, ErrForbidden
	}
	return actor, nil
}

func (inv Invitations) resolveAccount(parent context.Context, subject Subject) (string, error) {
	return inv.accessDB().Read(parent, "account", readTimeout, func(ctx context.Context, conn *pgx.Conn) (string, error) {
		var id string
		err := conn.QueryRow(ctx, accountSQL, subject.Issuer, subject.Name).Scan(&id)
		return id, err
	})
}
