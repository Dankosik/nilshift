package unary

import (
	"context"
	"net/http"
	"slices"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/web"
)

// Policy returns a bearer-authenticated [*web.ActorPolicy] requiring scopes
// that passes the validated scope slice to the handler and maps [*CallError]
// failures to RFC 9457 HTTP responses (returning 500 outcome_unknown for
// unconfirmed write failures). Returns nil if scopes is empty or any scope
// fails [delegation.ValidScope].
func Policy(scopes ...string) *web.ActorPolicy[[]string] {
	return Rejections{}.Policy(scopes...)
}

// Rejections customizes HTTP problem responses for domain-specific RPC-stage
// rejections in [Rejections.Policy].
type Rejections struct {
	// AlreadyExists handles RPC-stage gRPC AlreadyExists errors when non-nil.
	AlreadyExists func(http.ResponseWriter)
	// FailedPrecondition handles RPC-stage gRPC FailedPrecondition errors
	// when non-nil.
	FailedPrecondition func(http.ResponseWriter)
}

// Policy builds a bearer-authenticated [*web.ActorPolicy] requiring scopes
// with custom RPC-stage rejection writers from rejections. Returns nil if
// scopes is empty or any scope fails [delegation.ValidScope].
func (rejections Rejections) Policy(scopes ...string) *web.ActorPolicy[[]string] {
	if len(scopes) == 0 {
		return nil
	}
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
