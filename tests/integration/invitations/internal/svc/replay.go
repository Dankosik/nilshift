package svc

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/service/strict"
)

const (
	CreateStatus = http.StatusCreated
	ResendStatus = http.StatusAccepted
)

var (
	createReceipt = idempotency.JSON[string, Created]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: CreateStatus}
	resendReceipt = idempotency.JSON[string, ResendAccepted]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: ResendStatus}
)

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, email string) (Created, error) {
	created, err := createReceipt.DecodeResponse(saved)
	if err != nil || !strict.ValidUUID(created.ID) {
		return Created{}, idempotency.ErrUnresolved
	}
	target, err := authorizeReplay(ctx, db, actor, CreateInvitation, created.ID)
	if err != nil {
		return Created{}, err
	}
	original, err := createReceipt.DecodeIntent(saved)
	if err != nil || original == "" || original != target.Email {
		return Created{}, idempotency.ErrUnresolved
	}
	if original != email {
		return Created{}, idempotency.ErrMismatch
	}
	return created, nil
}

func authorizeReplay(ctx context.Context, db idempotency.RowQuerier, actor Actor, action Action, savedID string) (Invitation, error) {
	rec, err := invitation(ctx, db, actor, savedID)
	if errors.Is(err, ErrNotFound) {
		return Invitation{}, ErrReplayDenied
	}
	if err != nil {
		return Invitation{}, sourceError(ctx, err)
	}
	if !rec.member.allowsInvitationAction(action, actor, rec.target) {
		return Invitation{}, ErrReplayDenied
	}
	return rec.invitation, nil
}
