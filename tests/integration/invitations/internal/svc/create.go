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
)

type Invite struct {
	Email string
}

type Created struct {
	ID string `json:"id"`
}

func (inv Invitations) Create(parent context.Context, actor Actor, key string, req Invite) (Created, idempotency.Outcome, error) {
	email := req.Email
	return command.Run(parent, inv.db(), command.Op[Created]{
		Scope:       actor.InvitationScope(CreateInvitation, key),
		Observation: command.Observation{LogMessage: "create invitation", Denied: []error{ErrForbidden}, TimedOut: ErrDependencyTimeout, Unavailable: ErrDependencyUnavailable},
		CheckBeforeLookup: func() error {
			if !actor.valid() {
				return ErrForbidden
			}
			if !strict.ValidBareEmail(email) {
				return ErrInvalidEmail
			}
			if !CanInviteEmail(email) {
				return ErrForbidden
			}
			return nil
		},
		PrepareCandidateTx: func(ctx context.Context, tx pgx.Tx) (Created, idempotency.Receipt, error) {
			if err := RecheckCreateTx(ctx, tx, actor); err != nil {
				return Created{}, idempotency.Receipt{}, err
			}
			created := Created{ID: uuid.New().String()}
			candidateReceipt, err := createReceipt.Encode(email, created)
			return created, candidateReceipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, created Created, _ time.Time) error {
			return inv.insert(ctx, tx, actor, created.ID, email)
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (Created, error) {
			return replay(ctx, db, actor, saved, email)
		},
	})
}

func (inv Invitations) insert(ctx context.Context, tx pgx.Tx, actor Actor, id, email string) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
		VALUES ($1, $2, $3, $4)`, id, actor.TenantID, actor.PrincipalID, email)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	if inv.enqueueDeliveryTx != nil {
		if err := inv.enqueueDeliveryTx(ctx, tx, id); err != nil {
			return errors.Join(command.ErrEffectFailed, err)
		}
	}
	return nil
}
