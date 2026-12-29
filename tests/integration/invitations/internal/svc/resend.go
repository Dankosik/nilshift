package svc

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/invitations/notice"
)

type ResendAccepted struct {
	InvitationID string `json:"invitation_id"`
	RequestID    string `json:"request_id"`
}

var errResendDisabled = errors.New("invitation resend disabled")

func (inv Invitations) resend(parent context.Context, actor Actor, key, invitationID string) (ResendAccepted, idempotency.Outcome, error) {
	return command.Run(parent, inv.db(), command.Op[ResendAccepted]{
		Scope:       actor.InvitationScope(ResendInvitation, key),
		Observation: command.Observation{LogMessage: "resend invitation", Denied: []error{ErrForbidden, ErrResendLimited}, TimedOut: ErrDependencyTimeout, Unavailable: ErrDependencyUnavailable},
		CheckBeforeLookup: func() error {
			if !actor.valid() || !strict.ValidUUID(invitationID) {
				return ErrForbidden
			}
			return nil
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (ResendAccepted, idempotency.Receipt, error) {
			accepted := ResendAccepted{InvitationID: invitationID, RequestID: uuid.New().String()}
			candidate, err := resendReceipt.Encode(invitationID, accepted)
			return accepted, candidate, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, accepted ResendAccepted) error {
			id := accepted.InvitationID
			if err := authorizeResend(ctx, tx, actor, id); err != nil {
				return err
			}
			if inv.newResendsDisabled {
				return errResendDisabled
			}
			if err := claimResendSlot(ctx, tx, id); err != nil {
				return err
			}
			return inv.enqueueMailTx(ctx, tx, notice.Resend(id, accepted.RequestID))
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (ResendAccepted, error) {
			accepted, err := resendReceipt.DecodeResponse(saved)
			if err != nil || !strict.ValidUUID(accepted.InvitationID) || !strict.ValidUUID(accepted.RequestID) {
				return ResendAccepted{}, idempotency.ErrUnresolved
			}
			if _, err := authorizeReplay(ctx, db, actor, ResendInvitation, accepted.InvitationID); err != nil {
				return ResendAccepted{}, err
			}
			original, err := resendReceipt.DecodeIntent(saved)
			if err != nil || original != accepted.InvitationID {
				return ResendAccepted{}, idempotency.ErrUnresolved
			}
			if original != invitationID {
				return ResendAccepted{}, idempotency.ErrMismatch
			}
			return accepted, nil
		},
	})
}

const resendSourceSQL = `SELECT i.team_id, i.created_by, i.access_revoked,
		m.active, m.can_invite, m.can_read_invitations
	FROM app.invitation_resend_source i
	JOIN app.team_members m ON m.team_id=i.team_id AND m.account_id=$2
	WHERE i.team_id=$1 AND i.id=$3 FOR SHARE OF m`

const claimResendSQL = `INSERT INTO app.invitation_resends (invitation_id) VALUES ($1)
	ON CONFLICT (invitation_id) DO UPDATE SET requested_at = clock_timestamp()
	WHERE app.invitation_resends.requested_at <= clock_timestamp() - interval '1 minute'`

const resendSchemaSQL = `WITH required(rel, col, kind) AS (VALUES
		('app.invitation_resend_source'::regclass, 'id', 'uuid'::regtype),
		('app.invitation_resend_source'::regclass, 'team_id', 'uuid'::regtype),
		('app.invitation_resend_source'::regclass, 'created_by', 'uuid'::regtype),
		('app.invitation_resend_source'::regclass, 'access_revoked', 'boolean'::regtype),
		('app.invitation_resends'::regclass, 'invitation_id', 'uuid'::regtype),
		('app.invitation_resends'::regclass, 'requested_at', 'timestamptz'::regtype)
	)
	SELECT count(*) = (SELECT count(*) FROM required) FROM pg_catalog.pg_attribute
		WHERE NOT attisdropped AND (
			attrelid = 'app.invitation_resend_source'::regclass
			OR (` + requiredColumnSQL + ` AND (attname <> 'requested_at' OR atthasdef))
		) AND EXISTS (
			SELECT FROM required WHERE rel = attrelid AND col = attname AND kind = atttypid
		)`

func (inv Invitations) CheckSchemaWithResend(ctx context.Context) error {
	if err := inv.Checks().Schema(ctx); err != nil {
		return err
	}
	start := time.Now()
	err := postgres.CheckAccess(ctx, inv.DB, resendSchemaSQL)
	if err == nil {
		_, err = inv.DB.Exec(ctx, "EXPLAIN "+claimResendSQL, nil)
	}
	return postgres.RequiredAccessError(ctx, inv.observer().Observe(ctx, "resend_schema", start, err))
}

func (inv Invitations) CheckResendAccess(ctx context.Context) error {
	start := time.Now()
	err := postgres.CheckAccess(ctx, inv.DB, `SELECT
		has_column_privilege('app.invitation_resends', 'invitation_id', 'SELECT')
		AND has_column_privilege('app.invitation_resends', 'requested_at', 'SELECT')
		AND has_column_privilege('app.invitation_resends', 'invitation_id', 'INSERT')
		AND has_column_privilege('app.invitation_resends', 'requested_at', 'UPDATE')`)
	if err == nil {
		_, err = inv.DB.Exec(ctx, resendSourceSQL+" LIMIT 0", nil, nil, nil)
	}
	observer := postgres.Observer{Pool: inv.DB, Message: "invitation resend"}
	return observer.Observe(ctx, "delivery", start, err)
}

func authorizeResend(ctx context.Context, tx pgx.Tx, actor Actor, id string) error {
	var target InvitationAccess
	var member Membership
	err := tx.QueryRow(ctx, resendSourceSQL, actor.TenantID, actor.PrincipalID, id).
		Scan(&target.TeamID, &target.CreatedBy, &target.AccessRevoked, &member.Active, &member.CanInvite, &member.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrForbidden
	}
	if err != nil {
		return sourceError(ctx, err)
	}
	if !member.allowsInvitationAction(ResendInvitation, actor, target) {
		return ErrForbidden
	}
	return nil
}

func claimResendSlot(ctx context.Context, tx pgx.Tx, id string) error {
	tag, err := tx.Exec(ctx, claimResendSQL, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrResendLimited
	}
	return nil
}
