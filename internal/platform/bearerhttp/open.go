package bearerhttp

import (
	"context"
	"net/http"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
)

func Open(life *proc.Scope, source identity.TrustSource, profile identity.Profile, scope string) (*identity.Trust, func(http.Handler) http.Handler, error) {
	trust, err := identity.OpenTrust(source)
	if err != nil {
		return nil, nil, err
	}
	if err := life.OnClose(func(context.Context) error { trust.Close(); return nil }); err != nil {
		trust.Close()
		return nil, nil, err
	}
	var auth func(http.Handler) http.Handler
	if scope == "" {
		auth, err = identity.BearerForRoutes(trust, profile)
	} else {
		auth, err = identity.Bearer(trust, profile, scope)
	}
	if err != nil {
		return nil, nil, err
	}
	return trust, auth, nil
}
