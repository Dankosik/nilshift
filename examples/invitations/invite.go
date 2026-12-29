package invitations

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

var create = command.JSON[string, api.Created]{
	Operation: "invitations.create",
	Format:    idempotency.JSON[string, api.Created]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated},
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

func (s *server) invite(ctx context.Context, account, key string, body api.CreateInvitationRequest) (command.Result[api.Created], error) {
	if body.Email == nil || !strict.ValidBareEmail(*body.Email) {
		return command.Result[api.Created]{}, web.StatusError(http.StatusBadRequest)
	}
	email := *body.Email
	if _, domain, ok := strings.Cut(email, "@"); !ok || !strict.EqualFoldASCII(domain, "example.test") {
		return command.Result[api.Created]{}, command.ErrDenied
	}
	return create.Do(ctx, s.db, command.Attempt[string, api.Created]{
		TenantID:    s.team,
		PrincipalID: account,
		Key:         key,
		Intent:      email,
		Candidate:   api.Created{ID: uuid.New().String()},
		ApplyTx: func(ctx context.Context, tx pgx.Tx, address string, inv api.Created) error {
			return s.insertInvitation(ctx, tx, account, address, inv.ID)
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, inv api.Created) (string, error) {
			if !strict.ValidUUID(inv.ID) {
				return "", idempotency.ErrUnresolved
			}
			var address string
			err := q.QueryRow(ctx, replaySQL, s.team, account, inv.ID).Scan(&address)
			if errors.Is(err, pgx.ErrNoRows) {
				return "", command.ErrDenied
			}
			return address, err
		},
	})
}

func (s *server) insertInvitation(ctx context.Context, tx pgx.Tx, account, email, id string) error {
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
		return errors.Join(command.ErrEffectFailed, postgres.ErrTarget, err)
	}
	return nil
}
