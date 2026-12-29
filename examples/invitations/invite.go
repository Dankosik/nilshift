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
	Operation:   "invitations.create",
	Format:      idempotency.JSON[string, api.Created]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated},
	Equal:       command.EqualValues[string],
	Observation: command.Observation{Denied: []error{forbidden}},
}

func databaseError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: err}
	case errors.Is(err, forbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: err}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: err}
	}
	_, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
}

func (s *server) invite(ctx context.Context, account, key string, body api.CreateInvitationRequest) (api.Created, error) {
	if body.Email == nil || !strict.ValidBareEmail(*body.Email) {
		return api.Created{}, web.StatusError(http.StatusBadRequest)
	}
	email := *body.Email
	if _, domain, ok := strings.Cut(email, "@"); !ok || !strict.EqualFoldASCII(domain, "example.test") {
		return api.Created{}, forbidden
	}
	scope := idempotency.Scope{TenantID: s.team, PrincipalID: account, Key: key}
	created, _, err := create.Run(ctx, s.db, scope, email, api.Created{ID: uuid.New().String()},
		func(ctx context.Context, tx pgx.Tx, inv api.Created) error {
			if err := s.lockMember(ctx, tx, account); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `INSERT INTO app.invitations (id,team_id,created_by,email) VALUES ($1,$2,$3,$4)`, inv.ID, s.team, account, email)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return postgres.ErrTarget
			}
			if err := s.enqueue(ctx, tx, inv.ID); err != nil {
				return errors.Join(command.ErrEffectFailed, postgres.ErrTarget, err)
			}
			return nil
		},
		func(ctx context.Context, q idempotency.RowQuerier, saved string, inv api.Created) error {
			if !strict.ValidUUID(inv.ID) {
				return idempotency.ErrUnresolved
			}
			var address string
			err := q.QueryRow(ctx, replaySQL, s.team, account, inv.ID).Scan(&address)
			if errors.Is(err, pgx.ErrNoRows) {
				return forbidden
			}
			if err != nil {
				return err
			}
			if address != saved {
				return idempotency.ErrUnresolved
			}
			return nil
		})
	return created, err
}
