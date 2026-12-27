package unary

import (
	"context"
	"net/http"
	"slices"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func Policy(scopes ...string) *web.ActorPolicy[[]string] {
	required := slices.Clone(scopes)
	return identity.ActorPolicy(required, func(context.Context, identity.Access) ([]string, error) {
		return required, nil
	}, func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) })
}
