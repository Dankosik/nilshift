// Package bearertest provides in-process TLS OIDC/JWKS test issuers, signing
// keys, and bearer request helpers.
package bearertest

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
)

// Key holds an asymmetric test signing key pair and its JWS algorithm.
type Key struct {
	Private any
	Public  jose.JSONWebKey
	Alg     jose.SignatureAlgorithm
}

func signingKey(priv crypto.Signer, kid string, alg jose.SignatureAlgorithm) Key {
	return Key{
		Private: priv,
		Alg:     alg,
		Public: jose.JSONWebKey{
			Key:       priv.Public(),
			KeyID:     kid,
			Algorithm: string(alg),
			Use:       "sig",
		},
	}
}

var sharedRSAPrivateKey = sync.OnceValue(func() *rsa.PrivateKey {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return priv
})

// DefaultRSAKey returns an RS256 signing Key backed by a process-wide cached
// 2048-bit RSA key with key ID kid. Use NewRSAKey when a test requires a
// cryptographically distinct key pair.
func DefaultRSAKey(kid string) Key {
	return signingKey(sharedRSAPrivateKey(), kid, jose.RS256)
}

// NewRSAKey generates a fresh 2048-bit RS256 signing Key with key ID kid.
func NewRSAKey(t testing.TB, kid string) Key {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return signingKey(priv, kid, jose.RS256)
}

// NewECDSAKey generates a P-256 ES256 signing Key with key ID kid.
func NewECDSAKey(t testing.TB, kid string) Key {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return signingKey(priv, kid, jose.ES256)
}

// NewEdDSAKey generates an Ed25519 EdDSA signing Key with key ID kid.
func NewEdDSAKey(t testing.TB, kid string) Key {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return signingKey(priv, kid, jose.EdDSA)
}

// SignRaw signs claims as a compact JWS using explicit alg, optional kid, and headers.
func (k Key) SignRaw(alg jose.SignatureAlgorithm, kid string, headers map[jose.HeaderKey]any, claims map[string]any) (string, error) {
	key := k.Private
	if kid != "" {
		key = &jose.JSONWebKey{Key: k.Private, KeyID: kid, Algorithm: string(alg)}
	}
	opts := &jose.SignerOptions{}
	for hk, hv := range headers {
		opts.WithHeader(hk, hv)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: key}, opts)
	if err != nil {
		return "", err
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	jws, err := signer.Sign(payload)
	if err != nil {
		return "", err
	}
	return jws.CompactSerialize()
}

// SignToken signs claims with k's algorithm, key ID, and optional typ header.
func (k Key) SignToken(typ string, claims map[string]any) (string, error) {
	headers := map[jose.HeaderKey]any{}
	if typ != "" {
		headers[jose.HeaderType] = typ
	}
	return k.SignRaw(k.Alg, k.Public.KeyID, headers, claims)
}

// Sign calls SignToken and fails t on error.
func (k Key) Sign(t testing.TB, typ string, claims map[string]any) string {
	t.Helper()
	raw, err := k.SignToken(typ, claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// SignWithHeaders signs claims with k and custom JWS headers, failing t on error.
func (k Key) SignWithHeaders(t testing.TB, headers map[jose.HeaderKey]any, claims map[string]any) string {
	t.Helper()
	raw, err := k.SignRaw(k.Alg, k.Public.KeyID, headers, claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// Issuer runs an in-process HTTPS OIDC discovery and JWKS test server with
// controllable signing keys, clock, and handler overrides.
type Issuer struct {
	URL           string
	JWKSURL       string
	TokenURL      string
	EndSessionURL string
	Clock         atomic.Int64
	JWKSRequests  atomic.Int32
	TokenRequests atomic.Int32
	Key           Key

	server   *httptest.Server
	roots    *x509.CertPool
	basePath string

	mu               sync.Mutex
	jwksJSON         []byte
	discoveryHandler http.HandlerFunc
	certsHandler     http.HandlerFunc
	tokenHandler     http.HandlerFunc
}

// NewIssuer starts a TLS test Issuer mounted at /oidc.
func NewIssuer(t testing.TB) *Issuer {
	t.Helper()
	return NewIssuerAt(t, "/oidc")
}

// NewIssuerAt starts a TLS test Issuer mounted at basePath and closes it on t.Cleanup.
func NewIssuerAt(t testing.TB, basePath string) *Issuer {
	t.Helper()
	key := DefaultRSAKey("k1")
	jwksJSON, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public}})
	if err != nil {
		t.Fatal(err)
	}
	trimmed := strings.TrimSuffix(basePath, "/")
	iss := &Issuer{
		Key:      key,
		basePath: basePath,
		jwksJSON: jwksJSON,
	}
	iss.Clock.Store(time.Now().Unix())
	discoveryPath := trimmed + "/.well-known/openid-configuration"
	jwksPath := trimmed + "/jwks"
	tokenPath := trimmed + "/token"
	iss.server = httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case discoveryPath:
			iss.mu.Lock()
			h := iss.discoveryHandler
			iss.mu.Unlock()
			if h != nil {
				h(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			doc := struct {
				Issuer        string   `json:"issuer"`
				AuthURL       string   `json:"authorization_endpoint"`
				TokenURL      string   `json:"token_endpoint"`
				JWKSURL       string   `json:"jwks_uri"`
				EndSessionURL string   `json:"end_session_endpoint"`
				Algs          []string `json:"id_token_signing_alg_values_supported"`
			}{
				Issuer:        iss.URL,
				AuthURL:       iss.server.URL + trimmed + "/authorize",
				TokenURL:      iss.TokenURL,
				JWKSURL:       iss.JWKSURL,
				EndSessionURL: iss.EndSessionURL,
				Algs:          []string{"RS256", "ES256", "EdDSA"},
			}
			if err := json.MarshalWrite(w, doc); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
		case jwksPath:
			iss.JWKSRequests.Add(1)
			iss.mu.Lock()
			h := iss.certsHandler
			body := iss.jwksJSON
			iss.mu.Unlock()
			if h != nil {
				h(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		case tokenPath:
			iss.TokenRequests.Add(1)
			iss.mu.Lock()
			h := iss.tokenHandler
			iss.mu.Unlock()
			if h != nil {
				h(w, r)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	iss.server.StartTLS()
	iss.URL = iss.server.URL + basePath
	iss.JWKSURL = iss.server.URL + jwksPath
	iss.TokenURL = iss.server.URL + tokenPath
	iss.EndSessionURL = iss.server.URL + trimmed + "/logout"
	iss.roots = x509.NewCertPool()
	iss.roots.AddCert(iss.server.Certificate())
	return iss
}

// Certificate returns the TLS server certificate of i.
func (i *Issuer) Certificate() *x509.Certificate { return i.server.Certificate() }

// Roots returns a cloned *x509.CertPool trusting i's TLS certificate.
func (i *Issuer) Roots() *x509.CertPool { return i.roots.Clone() }

// PublishKeys replaces the served JWKS document with keys and clears any custom certs handler.
func (i *Issuer) PublishKeys(keys ...jose.JSONWebKey) {
	body, err := json.Marshal(jose.JSONWebKeySet{Keys: keys})
	if err != nil {
		panic(err)
	}
	i.PublishRawJWKS(body)
}

// PublishRawJWKS replaces the served JWKS body with raw bytes and clears any custom certs handler.
func (i *Issuer) PublishRawJWKS(body []byte) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.certsHandler = nil
	i.jwksJSON = append([]byte(nil), body...)
}

// SetDiscoveryHandler overrides the discovery endpoint handler (nil restores default).
func (i *Issuer) SetDiscoveryHandler(h http.HandlerFunc) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.discoveryHandler = h
}

// SetCertsHandler overrides the JWKS endpoint handler (nil restores default).
func (i *Issuer) SetCertsHandler(h http.HandlerFunc) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.certsHandler = h
}

// SetTokenHandler overrides the token endpoint handler (nil restores default 500).
func (i *Issuer) SetTokenHandler(h http.HandlerFunc) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.tokenHandler = h
}

// TrustSource writes i's TLS certificate to a temporary PEM file and returns an
// identity.TrustSource pointing at i.URL.
func (i *Issuer) TrustSource(t testing.TB) identity.TrustSource {
	t.Helper()
	file := filepath.Join(t.TempDir(), "issuer.pem")
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: i.Certificate().Raw})
	if err := os.WriteFile(file, cert, 0o600); err != nil {
		t.Fatal(err)
	}
	return identity.TrustSource{Issuer: i.URL, CAFile: file}
}

// AccessToken mints a signed at+jwt access token for profile, subject, and optional scopes.
func (i *Issuer) AccessToken(t testing.TB, profile identity.Profile, subject string, scopes ...string) string {
	t.Helper()
	claims := i.Claims("at+jwt")
	claims["aud"], claims["client_id"], claims["sub"] = profile.Audience, profile.ClientID, subject
	if len(scopes) == 0 {
		delete(claims, "scope")
	} else {
		claims["scope"] = strings.Join(scopes, " ")
	}
	return i.Sign(t, claims)
}

// Claims returns default baseline claims anchored at i.Clock for token type typ
// ("at+jwt", "JWT", or "logout+jwt").
func (i *Issuer) Claims(typ string) map[string]any {
	now := i.Clock.Load()
	c := map[string]any{
		"sub": "user",
		"iss": i.URL,
		"aud": "web",
		"iat": now,
		"exp": now + 600,
		"sid": "session",
	}
	switch typ {
	case "at+jwt":
		c["aud"] = "api"
		c["client_id"] = "web"
		c["jti"] = "access"
		c["scope"] = "create read"
	case "JWT":
		c["nonce"] = "nonce"
	case "logout+jwt":
		c["jti"] = "logout"
		c["events"] = map[string]any{"http://schemas.openid.net/event/backchannel-logout": struct{}{}}
	}
	return c
}

// SignToken signs claims as an at+jwt token using i.Key.
func (i *Issuer) SignToken(claims map[string]any) (string, error) {
	return i.signTokenWithKID(i.Key.Public.KeyID, claims)
}

func (i *Issuer) signTokenWithKID(kid string, claims map[string]any) (string, error) {
	return i.Key.SignRaw(i.Key.Alg, kid, map[jose.HeaderKey]any{jose.HeaderType: "at+jwt"}, claims)
}

// Sign calls SignToken and fails t on error.
func (i *Issuer) Sign(t testing.TB, claims map[string]any) string {
	t.Helper()
	return i.SignWithKID(t, i.Key.Public.KeyID, claims)
}

// SignWithKID signs claims as an at+jwt token with an explicit kid header and fails t on error.
func (i *Issuer) SignWithKID(t testing.TB, kid string, claims map[string]any) string {
	t.Helper()
	raw, err := i.signTokenWithKID(kid, claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// Trust builds an *identity.Trust wired to i's URL, TLS roots, and Clock,
// registering tr.Close on t.Cleanup.
func (i *Issuer) Trust(t testing.TB, overrides ...func(*identity.Config)) *identity.Trust {
	t.Helper()
	cfg := identity.Config{
		Issuer:          i.URL,
		Roots:           i.roots,
		MaxAge:          2 * time.Minute,
		RefreshInterval: time.Minute,
		Timeout:         2 * time.Second,
		MaxBytes:        16 << 10,
		Now:             func() time.Time { return time.Unix(i.Clock.Load(), 0) },
	}
	for _, fn := range overrides {
		fn(&cfg)
	}
	tr, err := identity.NewTrust(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tr.Close)
	return tr
}

// NewTrustServer starts a custom TLS httptest server and returns an
// *identity.Trust pointing at srv.URL+"/oidc", closed on t.Cleanup.
func NewTrustServer(t testing.TB, handler http.HandlerFunc, overrides ...func(*identity.Config)) *identity.Trust {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	srv.StartTLS()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	cfg := identity.Config{
		Issuer:          srv.URL + "/oidc",
		Roots:           roots,
		RefreshInterval: time.Minute,
		MaxAge:          time.Hour,
		Timeout:         time.Second,
		MaxBytes:        65536,
	}
	for _, fn := range overrides {
		fn(&cfg)
	}
	tr, err := identity.NewTrust(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tr.Close)
	return tr
}

// AuthenticatedContext runs rawToken through bearer.Bearer and returns the
// resulting authenticated request context carrying identity.SubjectToken.
func AuthenticatedContext(t testing.TB, trust *identity.Trust, profile identity.Profile, scope, rawToken string) context.Context {
	t.Helper()
	middleware, err := bearer.Bearer(trust, profile, scope)
	if err != nil {
		t.Fatal(err)
	}
	var got context.Context
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/authenticated", http.NoBody)
	req.Header.Set("Authorization", "Bearer "+rawToken)
	w := httptest.NewRecorder()
	middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Context() //nolint:fatcontext // captures authenticated context once synchronously
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(w, req)
	if w.Code != http.StatusOK || got == nil {
		t.Fatalf("bearer auth failed with HTTP %d", w.Code)
	}
	return got
}
