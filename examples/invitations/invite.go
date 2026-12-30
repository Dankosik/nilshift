package invitations

import (
	"context"
	"errors"
	"strings"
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

var ErrInvalidEmail = errors.New("invalid invitation email")

var create = command.JSON[string, Created]{
	Operation: "invitations.create",
	Format:    idempotency.JSON[string, Created]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 201},
	Equal:     command.EqualValues[string],
}

func databaseError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: err}
	case errors.Is(err, command.ErrDenied):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: err}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: err}
	}
	_, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
}

func (s *Service) Create(ctx context.Context, member Member, key string, invite Invite) (command.Result[Created], error) {
	if member.service != s || member.account == "" {
		return command.Result[Created]{}, command.ErrDenied
	}
	email := invite.Email
	if !strict.ValidBareEmail(email) {
		return command.Result[Created]{}, ErrInvalidEmail
	}
	if _, domain, ok := strings.Cut(email, "@"); !ok || !strict.EqualFoldASCII(domain, "example.test") {
		return command.Result[Created]{}, command.ErrDenied
	}
	return create.Do(ctx, s.db, command.Attempt[string, Created]{
		TenantID:    s.team,
		PrincipalID: member.account,
		Key:         key,
		Intent:      email,
		Candidate:   Created{ID: uuid.New().String()},
		ApplyTx: func(ctx context.Context, tx pgx.Tx, address string, inv Created, _ time.Time) error {
			return s.insertInvitation(ctx, tx, member.account, address, inv.ID)
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, inv Created) (string, error) {
			if !strict.ValidUUID(inv.ID) {
				return "", idempotency.ErrUnresolved
			}
			var address string
			err := q.QueryRow(ctx, replaySQL, s.team, member.account, inv.ID).Scan(&address)
			if errors.Is(err, pgx.ErrNoRows) {
				return "", command.ErrDenied
			}
			return address, err
		},
	})
}

func (s *Service) insertInvitation(ctx context.Context, tx pgx.Tx, account, email, id string) error {
	if err := s.lockMember(ctx, tx, account); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitations (id,team_id,created_by,email) VALUES ($1,$2,$3,$4)`, id, s.team, account, email)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	if err := s.enqueue(ctx, tx, id); err != nil {
		return errors.Join(command.ErrEffectFailed, err)
	}
	return nil
}
