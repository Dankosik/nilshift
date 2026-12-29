package trustassembly

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
)

func AttachTrust(life *proc.Scope, source identity.TrustSource) (*identity.Trust, error) {
	trust, err := identity.OpenTrust(source)
	if err != nil {
		return nil, err
	}
	if err := life.OwnClose(trust.Close); err != nil {
		return nil, err
	}
	return trust, nil
}

type Bearer struct {
	Trust      *identity.Trust
	Middleware func(http.Handler) http.Handler
}

func AttachBearer(life *proc.Scope, cfg identity.BearerConfig, scope string) (Bearer, error) {
	trust, err := AttachTrust(life, cfg.TrustSource)
	if err != nil {
		return Bearer{}, err
	}
	auth := Bearer{Trust: trust}
	if scope == "" {
		auth.Middleware, err = identity.BearerForRoutes(trust, cfg.Profile)
	} else {
		auth.Middleware, err = identity.Bearer(trust, cfg.Profile, scope)
	}
	if err != nil {
		return Bearer{}, err
	}
	return auth, nil
}

func (b Bearer) Ready(ctx context.Context) bool {
	return b.Trust.Ready(ctx) == nil
}
