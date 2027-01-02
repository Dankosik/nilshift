// Package bearerassembly wires OIDC bearer trust, authentication middleware,
// protected route groups, and literal unauthenticated route bypasses for
// Layer 2 HTTP runners.
package bearerassembly

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/proc"
)

// Bearer pairs a process-owned *identity.Trust with its bearer authentication
// middleware.
type Bearer struct {
	// Trust is the issuer trust source bound to the owning proc.Scope.
	Trust *identity.Trust
	// Middleware enforces bearer token verification on wrapped HTTP handlers.
	Middleware func(http.Handler) http.Handler
}

// Attach opens cfg.TrustSource on life and builds bearer authentication
// middleware for cfg.Profile. When scope is non-empty, every request must carry
// scope before reaching per-route protection; otherwise per-route checks apply.
func Attach(life *proc.Scope, cfg identity.BearerConfig, scope string) (Bearer, error) {
	trust, err := trustassembly.Attach(life, cfg.TrustSource)
	if err != nil {
		return Bearer{}, err
	}
	var middleware func(http.Handler) http.Handler
	if scope == "" {
		middleware, err = bearer.BearerForRoutes(trust, cfg.Profile)
	} else {
		middleware, err = bearer.Bearer(trust, cfg.Profile, scope)
	}
	if err != nil {
		return Bearer{}, err
	}
	return Bearer{Trust: trust, Middleware: middleware}, nil
}

// Ready reports whether b.Trust currently holds valid signing keys.
func (b Bearer) Ready(ctx context.Context) bool {
	return b.Trust.Ready(ctx) == nil
}
