package handler

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/invitations/internal/svc"
)

type ServiceContext struct {
	MaxBytes  int64
	Auth      func(http.Handler) http.Handler
	Authorize func(context.Context, svc.Action) (svc.Actor, error)
	Create    func(context.Context, svc.Actor, string, svc.Invite) (svc.Created, idempotency.Outcome, error)
	Resend    func(context.Context, svc.Actor, string, svc.ResendRequest) (command.Result[svc.ResendAccepted], error)
	Get       func(context.Context, svc.Actor, string) (svc.Invitation, error)
}

func NewServiceContext(maxBytes int64, teamID string, inv svc.Invitations) (*ServiceContext, error) {
	if maxBytes <= 0 || !strict.ValidUUID(teamID) || inv.DB == nil {
		return nil, errors.New("invitations requires a body limit, team and database")
	}
	return &ServiceContext{
		MaxBytes: maxBytes,
		Auth:     requireCaller,
		Authorize: func(ctx context.Context, action svc.Action) (svc.Actor, error) {
			access, ok := identity.Caller(ctx)
			if !ok {
				return svc.Actor{}, web.StatusError(http.StatusInternalServerError)
			}
			if !access.HasAllScopes(action.RequiredScopes()) {
				return svc.Actor{}, svc.ErrForbidden
			}
			return inv.Authorize(ctx, teamID, svc.Subject{Issuer: access.Issuer, Name: access.Subject}, action)
		},
		Create: inv.Create,
		Get:    inv.Get,
		Resend: inv.Resend,
	}, nil
}

func requireCaller(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := identity.Caller(r.Context()); !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		next.ServeHTTP(w, r)
	})
}
