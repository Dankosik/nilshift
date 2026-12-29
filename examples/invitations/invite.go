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

var createReceipt = idempotency.JSON[string, api.Created]{
	ComparisonVersion: 1,
	ResponseVersion:   1,
	HTTPStatus:        http.StatusCreated,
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
	created, _, err := command.Run(ctx, s.db, command.Op[api.Created]{
		Scope:       idempotency.Scope{TenantID: s.team, PrincipalID: account, Operation: "invitations.create", Key: key},
		Observation: command.Observation{Denied: []error{forbidden}},
		CheckBeforeLookup: func() error {
			if !strict.ValidUUID(s.team) || !strict.ValidUUID(account) || !strict.ValidUUID(key) {
				return command.ErrInvalid
			}
			return createReceipt.Validate()
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (api.Created, idempotency.Receipt, error) {
			inv := api.Created{ID: uuid.New().String()}
			receipt, err := createReceipt.Encode(email, inv)
			return inv, receipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, inv api.Created) error {
			return s.insertInvitation(ctx, tx, account, email, inv.ID)
		},
		Replay: func(ctx context.Context, q idempotency.RowQuerier, saved idempotency.Receipt) (api.Created, error) {
			return s.replayInvitation(ctx, q, account, email, saved)
		},
	})
	return created, err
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

func (s *server) replayInvitation(ctx context.Context, q idempotency.RowQuerier, account, email string, saved idempotency.Receipt) (api.Created, error) {
	inv, err := createReceipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(inv.ID) {
		return api.Created{}, idempotency.ErrUnresolved
	}
	var address string
	err = q.QueryRow(ctx, replaySQL, s.team, account, inv.ID).Scan(&address)
	if errors.Is(err, pgx.ErrNoRows) {
		return api.Created{}, forbidden
	}
	if err != nil {
		return api.Created{}, err
	}
	original, err := createReceipt.DecodeIntent(saved)
	if err != nil || original != address {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if original != email {
		return api.Created{}, idempotency.ErrMismatch
	}
	return inv, nil
}
