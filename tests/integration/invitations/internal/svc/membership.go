package svc

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
)

const membershipSQL = `SELECT active, can_invite, can_read_invitations
	FROM app.team_members WHERE team_id=$1 AND account_id=$2`

const lockMembershipSQL = membershipSQL + " FOR SHARE"

func CheckMembership(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, lockMembershipSQL+" LIMIT 0", nil, nil)
	if err != nil {
		return sourceError(ctx, err)
	}
	return nil
}

func (inv Invitations) ReadMembership(parent context.Context, actor Actor) (Membership, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	m, err := inv.db().Read(ctx, "membership", func(conn *pgx.Conn) (Membership, error) {
		return scanMembership(conn.QueryRow(ctx, membershipSQL, actor.TenantID, actor.PrincipalID))
	})
	if err != nil {
		return Membership{}, membershipReadError(ctx, err)
	}
	return m, nil
}

func RecheckCreateTx(ctx context.Context, tx pgx.Tx, actor Actor) error {
	m, err := scanMembership(tx.QueryRow(ctx, lockMembershipSQL, actor.TenantID, actor.PrincipalID))
	if err != nil {
		return membershipReadError(ctx, err)
	}
	if !m.Allows(CreateInvitation) {
		return ErrForbidden
	}
	return nil
}

func scanMembership(row pgx.Row) (Membership, error) {
	var m Membership
	err := row.Scan(&m.Active, &m.CanInvite, &m.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return Membership{}, ErrForbidden
	}
	return m, err
}

func membershipReadError(ctx context.Context, err error) error {
	if errors.Is(err, ErrForbidden) {
		return ErrForbidden
	}
	return sourceError(ctx, err)
}

func sourceError(ctx context.Context, err error) error {
	if errors.Is(err, ErrDependencyTimeout) && ctx.Err() == nil {
		return ErrSourceTimeout
	}
	return postgres.SourceFailure(ctx, err, ErrSourceTimeout, ErrSourceUnavailable)
}
