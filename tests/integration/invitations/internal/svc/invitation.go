package svc

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
)

const accountSQL = `SELECT account_id FROM app.invitation_accounts WHERE issuer=$1 AND subject=$2`

const invitationSQL = `SELECT i.id, i.email, i.team_id, i.created_by, i.access_revoked,
		m.active, m.can_invite, m.can_read_invitations
	FROM app.invitations i
	JOIN app.team_members m ON m.team_id=i.team_id AND m.account_id=$2
	WHERE i.team_id=$1 AND i.id=$3`

const mailSourceProjection = `SELECT id::text, email, access_revoked FROM app.invitation_mail_source`

const mailSourceSQL = mailSourceProjection + " WHERE id=$1"

const mailSourceRequiredColumnsSQL = `('app.invitations'::regclass, 'id', 'uuid'::regtype),
		('app.invitations'::regclass, 'email', 'text'::regtype),
		('app.invitations'::regclass, 'access_revoked', 'boolean'::regtype)`

const mailSourceSchemaSQL = `WITH required(rel, col, kind) AS (VALUES
		` + mailSourceRequiredColumnsSQL + `
	)
	SELECT ` + postgres.PrimarySQL + `
		AND NOT EXISTS (` + mailSourceProjection + ` WHERE false)
		AND NOT EXISTS (
			SELECT FROM required r WHERE NOT EXISTS (
				SELECT FROM pg_catalog.pg_attribute
				WHERE attrelid = 'app.invitation_mail_source'::regclass
					AND NOT attisdropped AND attname = r.col AND atttypid = r.kind
			)
		)
		AND count(*) = (SELECT count(*) FROM required) FROM pg_catalog.pg_attribute
		WHERE NOT attisdropped AND ` + requiredColumnSQL + ` AND EXISTS (
			SELECT FROM required WHERE rel = attrelid AND col = attname AND kind = atttypid
		)`

type MailSource struct {
	ID            string
	Email         string
	AccessRevoked bool
}

type Invitation struct {
	ID, Email string
}

func CheckInvitations(ctx context.Context, db *pgxpool.Pool) error {
	if _, err := db.Exec(ctx, accountSQL+" LIMIT 0", nil, nil); err != nil {
		return sourceError(ctx, err)
	}
	if _, err := db.Exec(ctx, invitationSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return sourceError(ctx, err)
	}
	return nil
}

func (inv Invitations) Get(parent context.Context, actor Actor, id string) (Invitation, error) {
	if !actor.valid() {
		return Invitation{}, ErrForbidden
	}
	if !strict.ValidUUID(id) {
		return Invitation{}, ErrNotFound
	}
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	rec, err := inv.db().Read(ctx, "read", func(conn *pgx.Conn) (invitationRecord, error) {
		rec, err := invitation(ctx, conn, actor, id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return invitationRecord{}, sourceError(ctx, err)
		}
		return rec, err
	})
	if err != nil {
		return Invitation{}, err
	}
	if !rec.member.CanReadInvitation(actor, rec.target) {
		return Invitation{}, ErrForbidden
	}
	return rec.invitation, nil
}

func (inv Invitations) CheckMailSource(ctx context.Context) error {
	return postgres.RequiredAccessError(ctx, inv.observer().CheckAccess(ctx, "ready", mailSourceSchemaSQL))
}

func (inv Invitations) MailSource(parent context.Context, id string) (MailSource, error) {
	if !strict.ValidUUID(id) {
		return MailSource{}, ErrNotFound
	}
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return inv.db().Read(ctx, "read", func(conn *pgx.Conn) (MailSource, error) {
		var src MailSource
		err := conn.QueryRow(ctx, mailSourceSQL, id).Scan(&src.ID, &src.Email, &src.AccessRevoked)
		return src, err
	})
}

type invitationRecord struct {
	invitation Invitation
	member     Membership
	target     InvitationAccess
}

func invitation(ctx context.Context, db idempotency.RowQuerier, actor Actor, id string) (invitationRecord, error) {
	var rec invitationRecord
	err := db.QueryRow(ctx, invitationSQL, actor.TenantID, actor.PrincipalID, id).Scan(
		&rec.invitation.ID, &rec.invitation.Email, &rec.target.TeamID, &rec.target.CreatedBy, &rec.target.AccessRevoked,
		&rec.member.Active, &rec.member.CanInvite, &rec.member.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return invitationRecord{}, ErrNotFound
	}
	if err != nil {
		return invitationRecord{}, err
	}
	return rec, nil
}
