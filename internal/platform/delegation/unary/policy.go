package unary

import (
	"context"
	"net/http"
	"slices"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func Policy(scopes ...string) *web.ActorPolicy[[]string] {
	return Rejections{}.Policy(scopes...)
}

type Rejections struct {
	AlreadyExists      func(http.ResponseWriter)
	FailedPrecondition func(http.ResponseWriter)
}

func (rejections Rejections) Policy(scopes ...string) *web.ActorPolicy[[]string] {
	for _, scope := range scopes {
		if !delegation.ValidScope(scope) {
			return nil
		}
	}
	required := slices.Clone(scopes)
	return bearer.ActorPolicy(required, func(context.Context, identity.Access) ([]string, error) {
		return slices.Clone(required), nil
	}, rejections.problem)
}
