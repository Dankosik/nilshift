package svc

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/invitations/internal/api"
)

const (
	CreateStatus = http.StatusCreated
	ResendStatus = http.StatusAccepted
)

var (
	createReceipt = idempotency.JSON[string, api.Created]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: CreateStatus}
	resendReceipt = idempotency.JSON[string, ResendAccepted]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: ResendStatus}
)

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, email string) (api.Created, error) {
	created, err := createReceipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(created.ID) {
		return api.Created{}, idempotency.ErrUnresolved
	}
	target, err := authorizeReplay(ctx, db, actor, CreateInvitation, created.ID)
	if err != nil {
		return api.Created{}, err
	}
	original, err := createReceipt.DecodeIntent(saved)
	if err != nil || original == "" || original != target.Email {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if original != email {
		return api.Created{}, idempotency.ErrMismatch
	}
	return created, nil
}

func authorizeReplay(ctx context.Context, db idempotency.RowQuerier, actor Actor, action Action, savedID string) (api.Invitation, error) {
	rec, err := invitation(ctx, db, actor, savedID)
	if errors.Is(err, ErrNotFound) {
		return api.Invitation{}, ErrReplayDenied
	}
	if err != nil {
		return api.Invitation{}, sourceError(ctx, err)
	}
	if !rec.member.allowsInvitationAction(action, actor, rec.target) {
		return api.Invitation{}, ErrReplayDenied
	}
	return rec.invitation, nil
}
