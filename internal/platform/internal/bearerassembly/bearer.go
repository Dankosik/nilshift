package bearerassembly

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/internal/trustassembly"
	"example.com/backend/internal/platform/proc"
)

type Bearer struct {
	Trust      *identity.Trust
	Middleware func(http.Handler) http.Handler
}

func Attach(life *proc.Scope, cfg identity.BearerConfig, scope string) (Bearer, error) {
	trust, err := trustassembly.AttachTrust(life, cfg.TrustSource)
	if err != nil {
		return Bearer{}, err
	}
	auth := Bearer{Trust: trust}
	if scope == "" {
		auth.Middleware, err = bearer.BearerForRoutes(trust, cfg.Profile)
	} else {
		auth.Middleware, err = bearer.Bearer(trust, cfg.Profile, scope)
	}
	if err != nil {
		return Bearer{}, err
	}
	return auth, nil
}

func (b Bearer) Ready(ctx context.Context) bool {
	return b.Trust.Ready(ctx) == nil
}
