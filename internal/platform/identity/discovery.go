package identity

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/url"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"

	"example.com/backend/internal/platform/service/strict"
)

// Endpoints holds validated HTTPS OIDC discovery endpoints for an issuer.
type Endpoints struct {
	AuthURL         string `json:"authorization_endpoint"`
	TokenURL        string `json:"token_endpoint"`
	JWKSURL         string `json:"jwks_uri"`
	EndSessionURL   string `json:"end_session_endpoint"`
	AuthResponseISS bool   `json:"authorization_response_iss_parameter_supported"`
}

func (t *Trust) metadata(ctx context.Context) (Endpoints, error) {
	if !t.initialized() {
		return Endpoints{}, ErrUnavailable
	}
	if err := t.contextErr(ctx); err != nil {
		return Endpoints{}, err
	}
	t.mu.Lock()
	ep := t.endpoints
	t.mu.Unlock()
	if ep.JWKSURL != "" {
		return ep, nil
	}
	if err := t.Ready(ctx); err != nil {
		return Endpoints{}, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.contextErr(ctx); err != nil {
		return Endpoints{}, err
	}
	return t.endpoints, nil
}

func validOAuthEndpoint(raw string) bool {
	base, query, _ := strings.Cut(raw, "?")
	if strings.HasSuffix(base, "//") || !validHTTPSURL(strings.TrimSuffix(base, "/")) {
		return false
	}
	if !strict.CleanText(query) || strings.ContainsAny(query, " #") {
		return false
	}
	_, err := url.ParseQuery(query)
	return err == nil
}

// TokenEndpoint returns the issuer's validated HTTPS OAuth token endpoint,
// triggering OIDC discovery if not yet cached.
func (t *Trust) TokenEndpoint(ctx context.Context) (string, error) {
	ep, err := t.metadata(ctx)
	if err != nil {
		return "", err
	}
	if !validOAuthEndpoint(ep.TokenURL) {
		return "", ErrUnavailable
	}
	return ep.TokenURL, nil
}

// Endpoints returns the issuer's validated HTTPS authorization, token, JWKS,
// and optional end-session endpoints, triggering OIDC discovery if needed.
func (t *Trust) Endpoints(ctx context.Context) (Endpoints, error) {
	ep, err := t.metadata(ctx)
	if err != nil {
		return Endpoints{}, err
	}
	if !validOAuthEndpoint(ep.AuthURL) || !validOAuthEndpoint(ep.TokenURL) ||
		(ep.EndSessionURL != "" && !validHTTPSURL(ep.EndSessionURL)) {
		return Endpoints{}, ErrUnavailable
	}
	return ep, nil
}

func (t *Trust) fetchDiscovery(ctx context.Context) (Endpoints, error) {
	ctx, cancel := context.WithTimeout(ctx, t.cfg.Timeout)
	defer cancel()
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, t.httpClient(0, t.cfg.MaxBytes)), t.cfg.Issuer)
	if err != nil {
		return Endpoints{}, fetchError(ctx, err)
	}
	var raw jsontext.Value
	if err := provider.Claims(&raw); err != nil {
		return Endpoints{}, ErrUnavailable
	}
	var doc struct {
		Issuer string `json:"issuer"`
		Endpoints
	}
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Issuer != t.cfg.Issuer || !validHTTPSURL(doc.JWKSURL) {
		return Endpoints{}, ErrUnavailable
	}
	return doc.Endpoints, nil
}
