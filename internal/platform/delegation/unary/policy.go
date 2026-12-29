package unary

import (
	"context"
	"net/http"
	"slices"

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
	required := slices.Clone(scopes)
	return identity.ActorPolicy(required, func(context.Context, identity.Access) ([]string, error) {
		return slices.Clone(required), nil
	}, rejections.problem)
}
