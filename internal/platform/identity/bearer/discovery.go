package identity

import (
	"context"

	"github.com/coreos/go-oidc/v3/oidc"
)

type Endpoints struct {
	AuthURL         string `json:"authorization_endpoint"`
	TokenURL        string `json:"token_endpoint"`
	JWKSURL         string `json:"jwks_uri"`
	EndSessionURL   string `json:"end_session_endpoint"`
	AuthResponseISS bool   `json:"authorization_response_iss_parameter_supported"`
}

func (t *Trust) metadata(ctx context.Context) (Endpoints, error) {
	if !t.initialized() || t.ctx.Err() != nil {
		return Endpoints{}, ErrUnavailable
	}
	t.mu.Lock()
	ep := t.endpoints
	t.mu.Unlock()
	if ep.JWKSURL == "" {
		if err := t.Ready(ctx); err != nil {
			return Endpoints{}, err
		}
		t.mu.Lock()
		ep = t.endpoints
		t.mu.Unlock()
	}
	return ep, nil
}

func (t *Trust) TokenEndpoint(ctx context.Context) (string, error) {
	ep, err := t.metadata(ctx)
	if err != nil {
		return "", err
	}
	if !validHTTPSURL(ep.TokenURL) {
		return "", ErrUnavailable
	}
	return ep.TokenURL, nil
}

func (t *Trust) Endpoints(ctx context.Context) (Endpoints, error) {
	ep, err := t.metadata(ctx)
	if err != nil {
		return Endpoints{}, err
	}
	if !validHTTPSURL(ep.AuthURL) || !validHTTPSURL(ep.TokenURL) ||
		(ep.EndSessionURL != "" && !validHTTPSURL(ep.EndSessionURL)) {
		return Endpoints{}, ErrUnavailable
	}
	return ep, nil
}

func (t *Trust) fetchDiscovery(ctx context.Context) (Endpoints, error) {
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, t.boundedClient()), t.cfg.Issuer)
	if err != nil {
		return Endpoints{}, ErrUnavailable
	}
	var endpoints Endpoints
	if err := provider.Claims(&endpoints); err != nil || !validHTTPSURL(endpoints.JWKSURL) {
		return Endpoints{}, ErrUnavailable
	}
	return endpoints, nil
}
