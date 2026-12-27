package unary

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func Policy(scopes ...string) *web.ActorPolicy[[]string] {
	return &web.ActorPolicy[[]string]{
		Scopes: scopes,
		Authorize: func(ctx context.Context) ([]string, error) {
			caller, ok := identity.Caller(ctx)
			if !ok {
				return nil, web.StatusError(http.StatusInternalServerError)
			}
			if !caller.HasAllScopes(scopes) {
				return nil, web.StatusError(http.StatusForbidden)
			}
			return scopes, nil
		},
		Problem: func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) },
	}
}
