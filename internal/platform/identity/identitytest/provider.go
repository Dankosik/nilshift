// Package identitytest provides an in-process TLS OIDC provider supporting
// authorization-code PKCE flows, RFC 8693 token exchange, key rotation,
// backchannel logout requests, and browser login helpers for tests.
package identitytest

import (
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"golang.org/x/oauth2"

	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/web"
)

// Secret is the test client secret expected by Provider's authorization-code token endpoint.
const Secret = "client-secret-canary"

// Provider simulates a TLS 1.3 OIDC identity provider with discovery, JWKS,
// PKCE authorization code exchange, RFC 8693 token exchange, and controllable
// outages, clock skew, key rotation, and session revocation.
type Provider struct {
	// Issuer is the provider's canonical HTTPS issuer URL.
	Issuer string
	// Roots trusts Provider's TLS certificate.
	Roots *x509.CertPool

	basePath, endpointPrefix string
	client, audience, scope  string
	key                      atomic.Pointer[bearertest.Key]
	clock                    atomic.Int64
	down                     atomic.Bool
	disableEndSession        atomic.Bool
	exchanges                atomic.Int32
	tokenExchanges           atomic.Int32

	mu                sync.Mutex
	server            *httptest.Server
	failNextHandshake bool
	failHandshake     func()
	codes             map[string]grant
	exchangeHandler   http.HandlerFunc
	exchangeClients   map[string]exchangeClient
	revokedSIDs       map[string]bool
	disabledSubjects  map[string]bool
	latest            Tokens
}

type exchangeClient struct {
	secret           string
	allowedAudiences map[string]bool
	ttl              time.Duration
}

type grant struct {
	subject, sid, nonce, redirect, challenge string
	accessSubject, accessSID, accessScope    string
}

// Tokens holds the token endpoint JSON response emitted by Provider.
type Tokens struct {
	Access  string `json:"access_token"`
	ID      string `json:"id_token,omitempty"`
	Type    string `json:"token_type"`
	Expires int    `json:"expires_in"`
}

// New starts a Provider mounted at /realms/test for clientID, audience, and scope.
func New(t testing.TB, clientID, audience, scope string) *Provider {
	t.Helper()
	return newProvider(t, "/realms/test", "/realms/test/protocol/openid-connect", clientID, audience, scope)
}

// NewAt starts a Provider mounted at basePath (endpoints under basePath/oauth2).
func NewAt(t testing.TB, basePath, clientID, audience, scope string) *Provider {
	t.Helper()
	trimmed := strings.TrimSuffix(basePath, "/")
	return newProvider(t, basePath, trimmed+"/oauth2", clientID, audience, scope)
}

func newProvider(t testing.TB, basePath, endpointPrefix, clientID, audience, scope string) *Provider {
	t.Helper()
	p := &Provider{
		basePath:         basePath,
		endpointPrefix:   endpointPrefix,
		client:           clientID,
		audience:         audience,
		scope:            "openid " + scope,
		codes:            make(map[string]grant),
		exchangeClients:  make(map[string]exchangeClient),
		revokedSIDs:      make(map[string]bool),
		disabledSubjects: make(map[string]bool),
		Roots:            x509.NewCertPool(),
	}
	p.RetireSigningKey(t)
	p.clock.Store(time.Now().UnixNano())
	server := httptest.NewTestServer(t, p)
	p.server = server
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		p.mu.Lock()
		shouldFail := p.failNextHandshake
		fail := p.failHandshake
		p.failNextHandshake = false
		p.failHandshake = nil
		p.mu.Unlock()
		if shouldFail {
			if fail != nil {
				fail()
			}
			return nil, errors.New("test handshake failure")
		}
		return nil, nil //nolint:nilnil // TLS uses the original server configuration for this handshake.
	}}
	server.StartTLS()
	p.Roots.AddCert(server.Certificate())
	p.Issuer = server.URL + basePath
	return p
}

func (p *Provider) origin() string {
	return strings.TrimSuffix(p.Issuer, p.basePath)
}

// AuthURL returns the provider's authorization endpoint URL.
func (p *Provider) AuthURL() string { return p.origin() + p.endpointPrefix + "/auth" }

// TokenURL returns the provider's token endpoint URL.
func (p *Provider) TokenURL() string { return p.origin() + p.endpointPrefix + "/token" }

// JWKSURL returns the provider's JWKS endpoint URL.
func (p *Provider) JWKSURL() string { return p.origin() + p.endpointPrefix + "/certs" }

// EndSessionURL returns the provider's end-session endpoint URL.
func (p *Provider) EndSessionURL() string { return p.origin() + p.endpointPrefix + "/logout" }

// FailNextHandshake closes idle client connections and causes the next TLS
// handshake to invoke beforeFailure (if non-nil) and abort with an error.
func (p *Provider) FailNextHandshake(beforeFailure func()) {
	p.mu.Lock()
	p.failNextHandshake = true
	p.failHandshake = beforeFailure
	p.mu.Unlock()
	p.server.CloseClientConnections()
}

func (p *Provider) nextKID() string {
	if p.key.Load() == nil {
		return "test"
	}
	return rand.Text()
}

// RetireSigningKey rotates the active signing key to a fresh RS256 key.
func (p *Provider) RetireSigningKey(t testing.TB) {
	t.Helper()
	p.key.Store(new(bearertest.NewRSAKey(t, p.nextKID())))
}

// UseECDSAKey replaces the active signing key with a fresh ES256 key.
func (p *Provider) UseECDSAKey(t testing.TB) {
	t.Helper()
	p.key.Store(new(bearertest.NewECDSAKey(t, p.nextKID())))
}

// UseEdDSAKey replaces the active signing key with a fresh EdDSA key.
func (p *Provider) UseEdDSAKey(t testing.TB) {
	t.Helper()
	p.key.Store(new(bearertest.NewEdDSAKey(t, p.nextKID())))
}

// Certificate returns Provider's TLS server certificate.
func (p *Provider) Certificate() *x509.Certificate { return p.server.Certificate() }

// Now returns Provider's virtual clock time.
func (p *Provider) Now() time.Time { return time.Unix(0, p.clock.Load()) }

// Advance moves Provider's virtual clock forward by d.
func (p *Provider) Advance(d time.Duration) { p.clock.Add(int64(d)) }

// Down toggles simulated 503 provider outages.
func (p *Provider) Down(down bool) { p.down.Store(down) }

// DisableEndSession toggles omitting end_session_endpoint from discovery metadata.
func (p *Provider) DisableEndSession(v bool) { p.disableEndSession.Store(v) }

// Exchanges returns the number of authorization-code exchanges handled.
func (p *Provider) Exchanges() int { return int(p.exchanges.Load()) }

// TokenExchanges returns the number of RFC 8693 token exchanges handled.
func (p *Provider) TokenExchanges() int { return int(p.tokenExchanges.Load()) }

// EnableTokenExchange registers an RFC 8693 token-exchange client with secret,
// delegated token TTL (default 30s), and allowed target audiences.
func (p *Provider) EnableTokenExchange(clientID, secret string, ttl time.Duration, audiences ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	allowed := make(map[string]bool, len(audiences))
	for _, aud := range audiences {
		allowed[aud] = true
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	p.exchangeClients[clientID] = exchangeClient{secret: secret, allowedAudiences: allowed, ttl: ttl}
}

// ExchangeHandler overrides RFC 8693 token-exchange HTTP handling (nil restores default).
func (p *Provider) ExchangeHandler(handler http.HandlerFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exchangeHandler = handler
}

// RevokeSession marks sid as revoked for subsequent token exchanges.
func (p *Provider) RevokeSession(sid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revokedSIDs[sid] = true
}

// DisableSubject marks or unmarks subject as disabled for token exchange.
func (p *Provider) DisableSubject(subject string, disabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if disabled {
		p.disabledSubjects[subject] = true
	} else {
		delete(p.disabledSubjects, subject)
	}
}

// Latest returns the most recently issued authorization-code Tokens.
func (p *Provider) Latest() Tokens {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.latest
}

// Authorize validates an OIDC PKCE authorization redirect URL and returns the
// callback URL carrying a freshly minted authorization code, state, and iss.
func (p *Provider) Authorize(t testing.TB, location, subject, sid string) string {
	t.Helper()
	u, err := url.Parse(location)
	if err != nil {
		t.Fatal("invalid authorization URL")
	}
	q := u.Query()
	u.RawQuery = ""
	if u.String() != p.AuthURL() ||
		q.Get("client_id") != p.client || q.Get("response_type") != "code" ||
		q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" ||
		q.Get("nonce") == "" || q.Get("state") == "" || q.Get("redirect_uri") == "" {
		t.Fatalf("invalid authorization request: %s", location)
	}
	code := rand.Text()
	p.mu.Lock()
	p.codes[code] = grant{
		subject: subject, sid: sid, nonce: q.Get("nonce"),
		accessSubject: subject, accessSID: sid, accessScope: p.scope,
		redirect: q.Get("redirect_uri"), challenge: q.Get("code_challenge"),
	}
	p.mu.Unlock()
	return q.Get("redirect_uri") + "?" + url.Values{
		"code": {code}, "state": {q.Get("state")}, "iss": {p.Issuer},
	}.Encode()
}

// AccessChanges overrides access-token claims issued for a pending authorization code.
type AccessChanges struct {
	Subject *string
	SID     *string
	Scope   *string
}

// ChangeAccess mutates the access-token claims that will be issued when code is exchanged.
func (p *Provider) ChangeAccess(t testing.TB, code string, changes AccessChanges) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	g, ok := p.codes[code]
	if !ok {
		t.Fatal("expected a pending authorization code")
	}
	if changes.Subject != nil {
		g.accessSubject = *changes.Subject
	}
	if changes.SID != nil {
		g.accessSID = *changes.SID
	}
	if changes.Scope != nil {
		g.accessScope = *changes.Scope
	}
	p.codes[code] = g
}

// ServeHTTP serves discovery, JWKS, authorization-code, and token-exchange endpoints.
func (p *Provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if p.down.Load() {
		http.Error(w, "provider-error-canary", http.StatusServiceUnavailable)
		return
	}
	discoveryPath := strings.TrimSuffix(p.basePath, "/") + "/.well-known/openid-configuration"
	if r.URL.Path == discoveryPath && r.Method == http.MethodGet {
		origin := p.server.URL
		if r.Host != "" {
			origin = "https://" + r.Host
		}
		meta := map[string]any{
			"issuer":                 origin + p.basePath,
			"authorization_endpoint": origin + p.endpointPrefix + "/auth",
			"token_endpoint":         origin + p.endpointPrefix + "/token",
			"jwks_uri":               origin + p.endpointPrefix + "/certs",
			"authorization_response_iss_parameter_supported": true,
			"id_token_signing_alg_values_supported":          []string{"RS256", "ES256", "EdDSA"},
		}
		if !p.disableEndSession.Load() {
			meta["end_session_endpoint"] = origin + p.endpointPrefix + "/logout"
		}
		web.JSON(w, http.StatusOK, meta)
		return
	}
	if r.URL.Path == p.endpointPrefix+"/certs" && r.Method == http.MethodGet {
		web.JSON(w, http.StatusOK, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{p.key.Load().Public}})
		return
	}
	if r.Method != http.MethodPost || r.ParseForm() != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if r.URL.Path == p.endpointPrefix+"/token" && r.PostForm.Get("grant_type") == "urn:ietf:params:oauth:grant-type:token-exchange" {
		p.tokenExchanges.Add(1)
		p.mu.Lock()
		handler := p.exchangeHandler
		p.mu.Unlock()
		if handler != nil {
			handler(w, r)
			return
		}
		p.serveTokenExchange(w, r)
		return
	}
	if user, pass, ok := r.BasicAuth(); !ok || user != p.client || pass != Secret {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.URL.Path != p.endpointPrefix+"/token" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if r.PostForm.Get("grant_type") != "authorization_code" {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"unsupported_grant_type"}`))
		return
	}
	p.exchanges.Add(1)
	code := r.PostForm.Get("code")
	p.mu.Lock()
	g, valid := p.codes[code]
	delete(p.codes, code)
	p.mu.Unlock()
	valid = valid && g.challenge == oauth2.S256ChallengeFromVerifier(r.PostForm.Get("code_verifier")) && g.redirect == r.PostForm.Get("redirect_uri")
	if !valid {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
		return
	}
	accessClaims := map[string]any{"sub": g.accessSubject, "sid": g.accessSID, "scope": g.accessScope}
	accessToken, err := p.sign("at+jwt", accessClaims)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	idToken, err := p.sign("JWT", map[string]any{"sub": g.subject, "sid": g.sid, "nonce": g.nonce})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	tokens := Tokens{
		Access:  accessToken,
		ID:      idToken,
		Type:    "Bearer",
		Expires: 300,
	}
	p.mu.Lock()
	p.latest = tokens
	p.mu.Unlock()
	web.JSON(w, http.StatusOK, tokens)
}

// Access signs an at+jwt access token with explicit sub, sid, and aud claims.
func (p *Provider) Access(t testing.TB, subject, sid, audience string) string {
	t.Helper()
	return p.SignAccess(t, map[string]any{"sub": subject, "sid": sid, "aud": audience})
}

// SignAccess signs an at+jwt access token merging claims over Provider defaults.
// Keys mapped to nil are omitted from the signed payload.
func (p *Provider) SignAccess(t testing.TB, claims map[string]any) string {
	t.Helper()
	raw, err := p.sign("at+jwt", claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// SignID signs an OIDC login ID token (typ JWT) merging claims over Provider defaults.
func (p *Provider) SignID(t testing.TB, claims map[string]any) string {
	t.Helper()
	raw, err := p.sign("JWT", claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// SignLogout signs an OIDC backchannel logout token (typ logout+jwt) merging
// claims over Provider defaults.
func (p *Provider) SignLogout(t testing.TB, claims map[string]any) string {
	t.Helper()
	raw, err := p.sign("logout+jwt", claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (p *Provider) sign(typ string, overrides map[string]any) (string, error) {
	now := p.Now()
	claims := map[string]any{
		"iss": p.Issuer, "aud": p.client, "sub": "employee", "sid": "device-a",
		"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(), "jti": rand.Text(),
	}
	switch typ {
	case "at+jwt":
		claims["aud"], claims["client_id"], claims["scope"] = p.audience, p.client, p.scope
	case "JWT":
		claims["email"] = "employee@example.invalid"
	case "logout+jwt":
		claims["events"] = map[string]any{"http://schemas.openid.net/event/backchannel-logout": struct{}{}}
	}
	maps.Copy(claims, overrides)
	maps.DeleteFunc(claims, func(_ string, value any) bool { return value == nil })
	key := p.key.Load()
	if key == nil {
		return "", errors.New("signing key unavailable")
	}
	return key.SignToken(typ, claims)
}

func (p *Provider) serveTokenExchange(w http.ResponseWriter, r *http.Request) {
	const accessType = "urn:ietf:params:oauth:token-type:access_token"
	user, pass, ok := r.BasicAuth()
	if ok {
		if u, err := url.QueryUnescape(user); err == nil {
			user = u
		}
		if s, err := url.QueryUnescape(pass); err == nil {
			pass = s
		}
	}
	targetAud := r.PostForm.Get("audience")
	p.mu.Lock()
	client, registered := p.exchangeClients[user]
	secret := client.secret
	ttl := client.ttl
	allowedTarget := registered && client.allowedAudiences[targetAud]
	p.mu.Unlock()
	if !ok || !registered || pass != secret {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized_client"}`))
		return
	}
	if r.PostForm.Get("subject_token_type") != accessType {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	if reqType := r.PostForm.Get("requested_token_type"); reqType != "" && reqType != accessType {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request"}`))
		return
	}
	raw := r.PostForm.Get("subject_token")
	key := p.key.Load()
	now := p.Now()
	jws, err := jose.ParseSignedCompact(raw, []jose.SignatureAlgorithm{key.Alg})
	if err != nil || len(jws.Signatures) != 1 || jws.Signatures[0].Header.ExtraHeaders[jose.HeaderType] != "at+jwt" {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	payload, err := jws.Verify(&key.Public)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	var claims struct {
		Iss string   `json:"iss"`
		Sub string   `json:"sub"`
		SID string   `json:"sid"`
		AZP string   `json:"azp"`
		Aud any      `json:"aud"`
		Exp *float64 `json:"exp"`
		NBF *float64 `json:"nbf"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Iss != p.Issuer || claims.Exp == nil ||
		!now.Before(time.Unix(int64(*claims.Exp), 0)) ||
		(claims.NBF != nil && now.Before(time.Unix(int64(*claims.NBF), 0))) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	p.mu.Lock()
	blocked := p.disabledSubjects[claims.Sub] || (claims.SID != "" && p.revokedSIDs[claims.SID])
	p.mu.Unlock()
	if claims.Sub == "" || blocked {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	audiences, _ := claims.Aud.([]any)
	if claims.AZP != user && claims.Aud != user && !slices.Contains(audiences, any(user)) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"access_denied","error_description":"Client is not within the token audience"}`))
		return
	}
	if !allowedTarget {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Requested audience not available"}`))
		return
	}
	expTime := time.Unix(int64(*claims.Exp), 0)
	exExp := now.Add(ttl)
	if exExp.After(expTime) {
		exExp = expTime
	}
	outClaims := map[string]any{
		"aud":       targetAud,
		"client_id": user,
		"azp":       user,
		"sub":       claims.Sub,
		"scope":     r.PostForm.Get("scope"),
		"iat":       now.Unix(),
		"exp":       exExp.Unix(),
	}
	if claims.SID == "" {
		outClaims["sid"] = nil
	} else {
		outClaims["sid"] = claims.SID
	}
	signed, err := p.sign("at+jwt", outClaims)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	web.JSON(w, http.StatusOK, struct {
		AccessToken     string `json:"access_token"`
		TokenType       string `json:"token_type"`
		IssuedTokenType string `json:"issued_token_type"`
		ExpiresIn       int    `json:"expires_in"`
	}{
		AccessToken:     signed,
		TokenType:       "Bearer",
		IssuedTokenType: accessType,
		ExpiresIn:       max(1, int(exExp.Sub(now).Seconds())),
	})
}
