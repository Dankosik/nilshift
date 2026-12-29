package svc

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

func requireCaller(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := identity.Caller(r.Context()); !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func NewServiceContext(maxBytes int64, teamID string, inv Invitations) (*ServiceContext, error) {
	if maxBytes <= 0 || !strict.ValidUUID(teamID) || inv.DB == nil {
		return nil, errors.New("invitations requires a body limit, team and database")
	}
	service := &ServiceContext{
		MaxBytes: maxBytes,
		Auth:     requireCaller,
		Authorize: func(ctx context.Context, action Action) (Actor, error) {
			access, ok := identity.Caller(ctx)
			if !ok {
				return Actor{}, ErrMissingCaller
			}
			return inv.authorize(ctx, teamID, access, action)
		},
		Create: inv.Create,
		Get:    inv.Get,
	}
	if inv.enqueueMailTx != nil {
		service.Resend = inv.resend
	}
	return service, nil
}

func (inv Invitations) authorize(ctx context.Context, teamID string, access identity.Access, action Action) (Actor, error) {
	if !action.permittedBy(permissions{read: access.HasScope(string(GetInvitation)), create: access.HasScope(string(CreateInvitation))}) {
		return Actor{}, ErrForbidden
	}
	accountID, err := inv.resolveAccount(ctx, access)
	if err != nil {
		return Actor{}, err
	}
	actor := Actor{TenantID: teamID, PrincipalID: accountID}
	if !actor.valid() {
		return Actor{}, ErrForbidden
	}
	member, err := inv.ReadMembership(ctx, actor)
	if err != nil {
		return Actor{}, err
	}
	if !member.Allows(action) {
		return Actor{}, ErrForbidden
	}
	return actor, nil
}

func (inv Invitations) resolveAccount(parent context.Context, access identity.Access) (string, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	accountID, err := inv.db().Read(ctx, "account", func(conn *pgx.Conn) (string, error) {
		var id string
		err := conn.QueryRow(ctx, accountSQL, access.Issuer, access.Subject).Scan(&id)
		return id, err
	})
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return "", ErrForbidden
		}
		return "", sourceError(ctx, err)
	}
	return accountID, nil
}
