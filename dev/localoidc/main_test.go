package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/internal/platform/web/pgapi"
)

type invitationsDevConfig struct {
	bearerapi.Config `yaml:",inline"`
	TeamID           string `yaml:"TeamID"`
}

func (c invitationsDevConfig) Validate() error {
	if !strict.ValidUUID(c.TeamID) {
		return configerr.New("invitations").Field("TeamID", configerr.Invalid)
	}
	return nil
}

type testPKI struct {
	caFile   string
	certFile string
	keyFile  string
	roots    *x509.CertPool
}

func generateTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now().UTC()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localoidc-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}

	caFile := filepath.Join(dir, "ca.crt")
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")

	writePEM(t, caFile, "CERTIFICATE", caDER, 0o644)
	writePEM(t, certFile, "CERTIFICATE", leafDER, 0o644)
	writePEM(t, keyFile, "EC PRIVATE KEY", leafKeyDER, 0o600)

	roots, err := tlsroots.LoadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	return testPKI{caFile: caFile, certFile: certFile, keyFile: keyFile, roots: roots}
}

func writePEM(t *testing.T, path, blockType string, der []byte, mode os.FileMode) {
	t.Helper()
	data := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

func listenLoopback(t *testing.T) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func TestParseArgsDefaultsAndOverrides(t *testing.T) {
	t.Parallel()

	cfg, err := parseArgs(nil)
	if err != nil {
		t.Fatalf("parseArgs(nil) unexpected error: %v", err)
	}
	if cfg.listen != "127.0.0.1:9443" {
		t.Fatalf("listen = %q, want 127.0.0.1:9443", cfg.listen)
	}
	if cfg.issuer != "https://127.0.0.1:9443/realms/local" {
		t.Fatalf("issuer = %q, want https://127.0.0.1:9443/realms/local", cfg.issuer)
	}
	if cfg.audience != "invitations" || cfg.clientID != "invitations-local" || cfg.subject != "alice" {
		t.Fatalf("unexpected identity defaults: %+v", cfg)
	}
	if cfg.scope != "invitations.get invitations.create" {
		t.Fatalf("scope = %q, want invitations.get invitations.create", cfg.scope)
	}
	if cfg.ttl != 8*time.Hour {
		t.Fatalf("ttl = %v, want 8h", cfg.ttl)
	}

	derived, err := parseArgs([]string{"-listen", "127.0.0.1:19443"})
	if err != nil {
		t.Fatalf("parseArgs custom listen unexpected error: %v", err)
	}
	if derived.issuer != "https://127.0.0.1:19443/realms/local" {
		t.Fatalf("derived issuer = %q, want https://127.0.0.1:19443/realms/local", derived.issuer)
	}

	ipv6, err := parseArgs([]string{"-listen", "[::1]:19443"})
	if err != nil {
		t.Fatalf("parseArgs ipv6 loopback unexpected error: %v", err)
	}
	if ipv6.issuer != "https://[::1]:19443/realms/local" {
		t.Fatalf("ipv6 derived issuer = %q, want https://[::1]:19443/realms/local", ipv6.issuer)
	}

	localhostIssuer, err := parseArgs([]string{"-listen", "127.0.0.1:9443", "-issuer", "https://localhost:9443/realms/local"})
	if err != nil {
		t.Fatalf("parseArgs localhost issuer unexpected error: %v", err)
	}
	if localhostIssuer.issuer != "https://localhost:9443/realms/local" {
		t.Fatalf("localhost issuer = %q", localhostIssuer.issuer)
	}
}

func TestParseArgsRefusesNonLoopbackAndInvalidConfig(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		args []string
	}{
		{name: "wildcard_ipv4", args: []string{"-listen", "0.0.0.0:9443"}},
		{name: "wildcard_ipv6", args: []string{"-listen", "[::]:9443"}},
		{name: "lan_ipv4", args: []string{"-listen", "192.168.1.10:9443"}},
		{name: "public_ipv4", args: []string{"-listen", "203.0.113.10:9443"}},
		{name: "hostname_localhost", args: []string{"-listen", "localhost:9443"}},
		{name: "ipv4_mapped_ipv6_loopback", args: []string{"-listen", "[::ffff:127.0.0.1]:9443"}},
		{name: "ipv6_zone_id", args: []string{"-listen", "[::1%lo0]:9443"}},
		{name: "zero_port", args: []string{"-listen", "127.0.0.1:0"}},
		{name: "non_canonical_listen", args: []string{"-listen", "[0:0:0:0:0:0:0:1]:9443"}},
		{name: "missing_port", args: []string{"-listen", "127.0.0.1"}},
		{name: "http_issuer", args: []string{"-issuer", "http://127.0.0.1:9443/realms/local"}},
		{name: "remote_issuer", args: []string{"-issuer", "https://issuer.example.invalid/realms/local"}},
		{name: "mismatched_issuer_port", args: []string{"-listen", "127.0.0.1:9444", "-issuer", "https://127.0.0.1:9443/realms/local"}},
		{name: "implicit_issuer_port_mismatch", args: []string{"-listen", "127.0.0.1:9443", "-issuer", "https://127.0.0.1/realms/local"}},
		{name: "issuer_with_query", args: []string{"-issuer", "https://127.0.0.1:9443/realms/local?x=1"}},
		{name: "issuer_with_trailing_slash", args: []string{"-issuer", "https://127.0.0.1:9443/realms/local/"}},
		{name: "empty_audience", args: []string{"-audience", ""}},
		{name: "empty_client_id", args: []string{"-client-id", ""}},
		{name: "empty_subject", args: []string{"-subject", ""}},
		{name: "invalid_scope_double_space", args: []string{"-scope", "invitations.get  invitations.create"}},
		{name: "invalid_scope_quote", args: []string{"-scope", `invitations."bad"`}},
		{name: "zero_ttl", args: []string{"-ttl", "0s"}},
		{name: "negative_ttl", args: []string{"-ttl", "-5m"}},
		{name: "excessive_ttl", args: []string{"-ttl", "25h"}},
		{name: "empty_cert", args: []string{"-cert", ""}},
		{name: "empty_key", args: []string{"-key", ""}},
		{name: "unexpected_positional_arg", args: []string{"extra"}},
		{name: "unknown_flag", args: []string{"-unknown"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := parseArgs(tc.args); err == nil {
				t.Fatalf("parseArgs(%v) succeeded, want error", tc.args)
			}
		})
	}
}

func TestIssuerServesTLS13DiscoveryJWKSAndVerifiesWithIdentityAndBearer(t *testing.T) {
	t.Parallel()

	pki := generateTestPKI(t)
	ln := listenLoopback(t)
	addr := ln.Addr().String()
	issuerURL := "https://" + addr + "/realms/local"
	tokenPath := filepath.Join(t.TempDir(), "secrets", "invitations.token")

	cfg, err := parseArgs([]string{
		"-listen", addr,
		"-cert", pki.certFile,
		"-key", pki.keyFile,
		"-issuer", issuerURL,
		"-audience", "invitations",
		"-client-id", "invitations-local",
		"-subject", "alice",
		"-scope", "invitations.get invitations.create",
		"-token-file", tokenPath,
	})
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	var stdout, stderr bytes.Buffer
	running, err := start(ctx, cfg, ln, &stdout, &stderr)
	if err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		if err := running.wait(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})

	info, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("stat token file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("token file mode = %o, want 0600", perm)
	}
	rawTokenBytes, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("read token file: %v", err)
	}
	token := strings.TrimSpace(string(rawTokenBytes))
	if token == "" {
		t.Fatal("token file is empty")
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout must stay empty when -token-file is set, got %q", stdout.String())
	}
	if strings.Contains(stderr.String(), token) {
		t.Fatal("stderr leaked raw bearer token when -token-file is set")
	}
	for _, want := range []string{"LOCAL LOOPBACK DEVELOPMENT ONLY", issuerURL, "/.well-known/openid-configuration", "/jwks.json", tokenPath} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr missing %q: %s", want, stderr.String())
		}
	}

	tls12Client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pki.roots,
				MinVersion: tls.VersionTLS12,
				MaxVersion: tls.VersionTLS12,
			},
		},
	}
	defer tls12Client.CloseIdleConnections()
	tls12Req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+addr+"/jwks.json", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := tls12Client.Do(tls12Req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("TLS 1.2 client unexpectedly connected; want TLS 1.3 only")
	}

	tls13Client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pki.roots,
				MinVersion: tls.VersionTLS13,
			},
		},
	}
	defer tls13Client.CloseIdleConnections()

	discReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, issuerURL+"/.well-known/openid-configuration", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	discResp, err := tls13Client.Do(discReq)
	if err != nil {
		t.Fatalf("GET discovery: %v", err)
	}
	discBody, readErr := io.ReadAll(discResp.Body)
	_ = discResp.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if discResp.StatusCode != http.StatusOK {
		t.Fatalf("discovery status = %d, want 200", discResp.StatusCode)
	}
	if discResp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("discovery Cache-Control = %q, want no-store", discResp.Header.Get("Cache-Control"))
	}
	if discResp.TLS == nil || discResp.TLS.Version != tls.VersionTLS13 {
		t.Fatalf("discovery TLS version = %#x, want TLS 1.3", discResp.TLS.Version)
	}
	var doc discoveryDocument
	if err := json.Unmarshal(discBody, &doc); err != nil {
		t.Fatalf("unmarshal discovery: %v", err)
	}
	if doc.Issuer != issuerURL || doc.JWKSURI != "https://"+addr+"/jwks.json" {
		t.Fatalf("unexpected discovery doc: %+v", doc)
	}

	jwksReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, doc.JWKSURI, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	jwksResp, err := tls13Client.Do(jwksReq)
	if err != nil {
		t.Fatalf("GET jwks: %v", err)
	}
	jwksBody, readErr := io.ReadAll(jwksResp.Body)
	_ = jwksResp.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if jwksResp.StatusCode != http.StatusOK {
		t.Fatalf("jwks status = %d, want 200", jwksResp.StatusCode)
	}
	var jwks struct {
		Keys []map[string]any `json:"keys"`
	}
	if err := json.Unmarshal(jwksBody, &jwks); err != nil {
		t.Fatalf("unmarshal jwks: %v", err)
	}
	if len(jwks.Keys) != 1 {
		t.Fatalf("jwks key count = %d, want 1", len(jwks.Keys))
	}
	key := jwks.Keys[0]
	if key["kty"] != "RSA" || key["alg"] != "RS256" || key["use"] != "sig" || key["kid"] == "" {
		t.Fatalf("unexpected JWK fields: %v", key)
	}
	for _, secretField := range []string{"d", "p", "q", "dp", "dq", "qi", "k"} {
		if _, present := key[secretField]; present {
			t.Fatalf("JWKS exposed private key field %q", secretField)
		}
	}

	postReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, doc.JWKSURI, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	postResp, err := tls13Client.Do(postReq)
	if err != nil {
		t.Fatalf("POST jwks: %v", err)
	}
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST jwks status = %d, want 405", postResp.StatusCode)
	}

	missingReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+addr+"/not-found", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	missingResp, err := tls13Client.Do(missingReq)
	if err != nil {
		t.Fatalf("GET /not-found: %v", err)
	}
	_ = missingResp.Body.Close()
	if missingResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /not-found status = %d, want 404", missingResp.StatusCode)
	}

	trust, err := identity.OpenTrust(identity.TrustSource{
		Issuer: issuerURL,
		CAFile: pki.caFile,
	})
	if err != nil {
		t.Fatalf("identity.OpenTrust: %v", err)
	}
	defer trust.Close()

	profile := identity.Profile{Audience: "invitations", ClientID: "invitations-local"}
	access, err := trust.Access(t.Context(), token, profile)
	if err != nil {
		t.Fatalf("trust.Access valid token: %v", err)
	}
	if access.Issuer != issuerURL || access.Subject != "alice" || access.ClientID != "invitations-local" {
		t.Fatalf("unexpected verified access claims: %+v", access)
	}
	if !access.HasExactScopes([]string{"invitations.get", "invitations.create"}) {
		t.Fatalf("verified scope = %q, want invitations.get invitations.create", access.Scope)
	}

	if _, err := trust.Access(t.Context(), token, identity.Profile{Audience: "wrong-aud", ClientID: "invitations-local"}); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("wrong audience err = %v, want identity.ErrInvalid", err)
	}
	if _, err := trust.Access(t.Context(), token, identity.Profile{Audience: "invitations", ClientID: "wrong-client"}); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("wrong client_id err = %v, want identity.ErrInvalid", err)
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3 JWS segments, got %d", len(parts))
	}
	tamperedSig := "A" + parts[2][1:]
	if tamperedSig == parts[2] {
		tamperedSig = "B" + parts[2][1:]
	}
	tampered := parts[0] + "." + parts[1] + "." + tamperedSig
	if _, err := trust.Access(t.Context(), tampered, profile); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("tampered signature err = %v, want identity.ErrInvalid", err)
	}

	writeProblem := func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) }
	createPolicy := bearer.AccessPolicy(writeProblem, "invitations.get", "invitations.create")
	adminPolicy := bearer.AccessPolicy(writeProblem, "invitations.admin")
	routes := web.Routes{
		Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
			register("POST /v1/invitations", "createInvitation", []string{"invitations.get", "invitations.create"}, func(w http.ResponseWriter, r *http.Request) {
				caller, ok := createPolicy.RequireActor(w, r)
				if !ok || caller.Subject != "alice" || caller.Issuer != issuerURL || caller.ClientID != "invitations-local" {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusCreated)
			})
			register("POST /v1/admin", "adminAction", []string{"invitations.admin"}, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			})
		},
		Policies: map[string]web.RoutePolicy{
			"createInvitation": createPolicy.Route(),
			"adminAction":      adminPolicy.Route(),
		},
	}
	handler, err := bearer.Handler(trust, profile, routes)
	if err != nil {
		t.Fatalf("bearer.Handler: %v", err)
	}

	okReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.test/v1/invitations", http.NoBody)
	okReq.Header.Set("Authorization", "Bearer "+token)
	okRec := httptest.NewRecorder()
	handler.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusCreated {
		t.Fatalf("authorized request status = %d, want 201 (%s)", okRec.Code, okRec.Body.String())
	}

	forbidReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.test/v1/admin", http.NoBody)
	forbidReq.Header.Set("Authorization", "Bearer "+token)
	forbidRec := httptest.NewRecorder()
	handler.ServeHTTP(forbidRec, forbidReq)
	if forbidRec.Code != http.StatusForbidden {
		t.Fatalf("insufficient scope status = %d, want 403", forbidRec.Code)
	}

	missingAuthReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.test/v1/invitations", http.NoBody)
	missingAuthRec := httptest.NewRecorder()
	handler.ServeHTTP(missingAuthRec, missingAuthReq)
	if missingAuthRec.Code != http.StatusUnauthorized || missingAuthRec.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("missing auth status=%d www-auth=%q, want 401 Bearer", missingAuthRec.Code, missingAuthRec.Header().Get("WWW-Authenticate"))
	}

	for _, badProfile := range []identity.Profile{
		{Audience: "other", ClientID: "invitations-local"},
		{Audience: "invitations", ClientID: "other-client"},
	} {
		wrongHandler, err := bearer.Handler(trust, badProfile, routes)
		if err != nil {
			t.Fatalf("bearer.Handler %+v: %v", badProfile, err)
		}
		unauthReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.test/v1/invitations", http.NoBody)
		unauthReq.Header.Set("Authorization", "Bearer "+token)
		unauthRec := httptest.NewRecorder()
		wrongHandler.ServeHTTP(unauthRec, unauthReq)
		if unauthRec.Code != http.StatusUnauthorized || unauthRec.Header().Get("WWW-Authenticate") != `Bearer error="invalid_token"` {
			t.Fatalf("mismatched profile %+v status=%d www-auth=%q, want 401 invalid_token", badProfile, unauthRec.Code, unauthRec.Header().Get("WWW-Authenticate"))
		}
	}
}

func TestIssuerRootPathAndStdoutMode(t *testing.T) {
	t.Parallel()

	pki := generateTestPKI(t)
	ln := listenLoopback(t)
	addr := ln.Addr().String()
	issuerURL := "https://" + addr

	cfg, err := parseArgs([]string{
		"-listen", addr,
		"-cert", pki.certFile,
		"-key", pki.keyFile,
		"-issuer", issuerURL,
	})
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	var stdout, stderr bytes.Buffer
	running, err := start(ctx, cfg, ln, &stdout, &stderr)
	if err != nil {
		cancel()
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		if err := running.wait(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})

	token := strings.TrimSpace(stdout.String())
	if token == "" {
		t.Fatal("expected token on stdout when -token-file is omitted")
	}
	if strings.Contains(stderr.String(), token) {
		t.Fatal("stderr must not include raw token")
	}

	trust, err := identity.OpenTrust(identity.TrustSource{Issuer: issuerURL, CAFile: pki.caFile})
	if err != nil {
		t.Fatalf("identity.OpenTrust: %v", err)
	}
	defer trust.Close()

	access, err := trust.Access(t.Context(), token, identity.Profile{Audience: defaultAudience, ClientID: defaultClientID})
	if err != nil {
		t.Fatalf("trust.Access root issuer: %v", err)
	}
	if access.Issuer != issuerURL || access.Subject != defaultSubject {
		t.Fatalf("unexpected access: %+v", access)
	}
}

func TestWriteTokenFileRefusesSymlinkAndTightensPermissions(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	victim := filepath.Join(dir, "victim.txt")
	if err := os.WriteFile(victim, []byte("original\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "token.link")
	if err := os.Symlink(victim, link); err != nil {
		t.Fatal(err)
	}

	if err := writeTokenFile(link, "secret-token"); err == nil {
		t.Fatal("writeTokenFile succeeded on symlink, want error")
	}
	got, err := os.ReadFile(victim)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "original\n" {
		t.Fatalf("symlink target was modified: %q", string(got))
	}

	existing := filepath.Join(dir, "loose.token")
	if err := os.WriteFile(existing, []byte("old\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeTokenFile(existing, "fresh-token"); err != nil {
		t.Fatalf("writeTokenFile existing: %v", err)
	}
	info, err := os.Stat(existing)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("overwritten token mode = %o, want 0600", perm)
	}
	data, err := os.ReadFile(existing)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "fresh-token\n" {
		t.Fatalf("overwritten token content = %q, want fresh-token\\n", string(data))
	}

	trailingDir := filepath.Join(dir, "newtokens")
	if err := writeTokenFile(trailingDir+string(filepath.Separator), "secret-token"); err == nil {
		t.Fatal("writeTokenFile succeeded on trailing-slash path, want error")
	}
	if _, err := os.Stat(trailingDir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("trailing-slash token-file unexpectedly created path: %v", err)
	}
}

func TestStartFailsBeforeWritingTokenFileOnInvalidTLS(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "should-not-exist.token")
	cfg, err := parseArgs([]string{
		"-cert", filepath.Join(dir, "missing.crt"),
		"-key", filepath.Join(dir, "missing.key"),
		"-token-file", tokenPath,
	})
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}
	var stdout, stderr bytes.Buffer
	if _, err := start(t.Context(), cfg, nil, &stdout, &stderr); err == nil {
		t.Fatal("start succeeded with missing TLS cert, want error")
	}
	if _, err := os.Stat(tokenPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("token file stat err = %v, want fs.ErrNotExist", err)
	}
}

func TestSetupRenderedInvitationsConfigValidatesAndVerifiesWithLocalOIDC(t *testing.T) {
	setupScript, err := filepath.Abs(filepath.Join("..", "..", "deploy", "dev", "setup.sh"))
	if err != nil {
		t.Fatal(err)
	}
	ln := listenLoopback(t)
	_, oidcPort, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	renderCmd := exec.CommandContext(t.Context(), "bash", "-euo", "pipefail", "-c",
		`source "$1"; validate_env_overrides; render_invitations_config`, "_", setupScript)
	renderCmd.Env = append(os.Environ(), "NILSHIFT_DEV_OIDC_PORT="+oidcPort)
	rendered, err := renderCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("render_invitations_config failed: %v\n%s", err, rendered)
	}

	workDir := t.TempDir()
	pki := generateTestPKI(t)
	localDir := filepath.Join(workDir, "deploy", "dev", ".local")
	certsDir := filepath.Join(localDir, "certs")
	secretsDir := filepath.Join(localDir, "secrets")
	if err := os.MkdirAll(certsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(secretsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	copyTestFile(t, pki.caFile, filepath.Join(certsDir, "ca.crt"), 0o644)
	copyTestFile(t, pki.certFile, filepath.Join(certsDir, "server.crt"), 0o644)
	copyTestFile(t, pki.keyFile, filepath.Join(certsDir, "server.key"), 0o600)
	if err := os.WriteFile(filepath.Join(secretsDir, "invitations_app.password"), []byte("local-dev-secret-password\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "invitations.yaml"), rendered, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Chdir(workDir)

	cfg, err := service.Load[invitationsDevConfig]("deploy/dev/.local/invitations.yaml")
	if err != nil {
		t.Fatalf("service.Load invitations.yaml: %v", err)
	}
	if cfg.TeamID != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("TeamID = %q, want 11111111-1111-4111-8111-111111111111", cfg.TeamID)
	}
	if cfg.Identity.Audience != "invitations" || cfg.Identity.ClientID != "invitations-local" {
		t.Fatalf("unexpected Identity profile: %+v", cfg.Identity.Profile)
	}
	if cfg.Identity.Issuer != "https://127.0.0.1:"+oidcPort+"/realms/local" {
		t.Fatalf("Identity.Issuer = %q", cfg.Identity.Issuer)
	}
	if err := web.ValidateHTTPS(cfg.Server); err != nil {
		t.Fatalf("web.ValidateHTTPS: %v", err)
	}
	if err := pgapi.ValidateWrites(cfg.TimeoutMillis, []postgres.WriteBudget{postgres.DefaultWriteBudget()}); err != nil {
		t.Fatalf("pgapi.ValidateWrites: %v", err)
	}
	if err := cfg.Identity.Validate(); err != nil {
		t.Fatalf("cfg.Identity.Validate: %v", err)
	}
	if _, err := web.PrepareTLS(cfg.TLS); err != nil {
		t.Fatalf("web.PrepareTLS: %v", err)
	}
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "PG") {
			t.Setenv(name, "")
			if err := os.Unsetenv(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	pgCtx, pgCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer pgCancel()
	if _, err := postgres.PreparePool(pgCtx, "invitations", cfg.Postgres); err != nil {
		t.Fatalf("postgres.PreparePool: %v", err)
	}

	oidcCfg, err := parseArgs([]string{
		"-listen", ln.Addr().String(),
		"-cert", cfg.TLS.CertFile,
		"-key", cfg.TLS.KeyFile,
		"-issuer", cfg.Identity.Issuer,
		"-audience", cfg.Identity.Audience,
		"-client-id", cfg.Identity.ClientID,
		"-subject", "alice",
		"-scope", "invitations.get invitations.create",
		"-token-file", "deploy/dev/.local/secrets/invitations.token",
	})
	if err != nil {
		t.Fatalf("parseArgs from generated config: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var stdout, stderr bytes.Buffer
	running, err := start(ctx, oidcCfg, ln, &stdout, &stderr)
	if err != nil {
		cancel()
		t.Fatalf("start localoidc: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		if err := running.wait(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})

	tokenBytes, err := os.ReadFile("deploy/dev/.local/secrets/invitations.token")
	if err != nil {
		t.Fatal(err)
	}
	trust, err := identity.OpenTrust(cfg.Identity.TrustSource)
	if err != nil {
		t.Fatalf("identity.OpenTrust from generated config: %v", err)
	}
	defer trust.Close()

	access, err := trust.Access(t.Context(), strings.TrimSpace(string(tokenBytes)), cfg.Identity.Profile)
	if err != nil {
		t.Fatalf("trust.Access against generated config: %v", err)
	}
	if access.Subject != "alice" || !access.HasExactScopes([]string{"invitations.get", "invitations.create"}) {
		t.Fatalf("unexpected verified access: %+v", access)
	}

	overrideCmd := exec.CommandContext(t.Context(), "bash", "-euo", "pipefail", "-c",
		`source "$1"; validate_env_overrides; render_invitations_config`, "_", setupScript)
	overrideCmd.Env = append(os.Environ(),
		"NILSHIFT_DEV_PROJECT=wt_custom",
		"NILSHIFT_DEV_PG_PORT=15432",
		"NILSHIFT_DEV_NATS_PORT=14222",
		"NILSHIFT_DEV_OIDC_PORT=19443",
		"NILSHIFT_DEV_API_PORT=18443",
	)
	overrideOut, err := overrideCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("override render failed: %v\n%s", err, overrideOut)
	}
	overrideFile := filepath.Join(workDir, "override.yaml")
	if err := os.WriteFile(overrideFile, overrideOut, 0o600); err != nil {
		t.Fatal(err)
	}
	overrideCfg, err := service.Load[invitationsDevConfig](overrideFile)
	if err != nil {
		t.Fatalf("service.Load override.yaml: %v", err)
	}
	if overrideCfg.ListenOn != "127.0.0.1:18443" ||
		overrideCfg.Identity.Issuer != "https://127.0.0.1:19443/realms/local" ||
		overrideCfg.Postgres.Address != "127.0.0.1:15432" {
		t.Fatalf("override ports not reflected: listen=%q issuer=%q pg=%q",
			overrideCfg.ListenOn, overrideCfg.Identity.Issuer, overrideCfg.Postgres.Address)
	}

	for _, badEnv := range [][]string{
		{"NILSHIFT_DEV_PG_PORT=0"},
		{"NILSHIFT_DEV_PG_PORT=70000"},
		{"NILSHIFT_DEV_PG_PORT=8443"},
		{"NILSHIFT_DEV_PROJECT=../escape"},
	} {
		badCmd := exec.CommandContext(t.Context(), "bash", "-euo", "pipefail", "-c",
			`source "$1"; validate_env_overrides`, "_", setupScript)
		badCmd.Env = append(os.Environ(), badEnv...)
		if out, err := badCmd.CombinedOutput(); err == nil {
			t.Fatalf("validate_env_overrides(%v) succeeded, want error:\n%s", badEnv, out)
		}
	}
}

func TestSetupEnsureCertsRefreshesExpiringCertificates(t *testing.T) {
	t.Parallel()

	setupScript, err := filepath.Abs(filepath.Join("..", "..", "deploy", "dev", "setup.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Fatalf("openssl required for cert expiry test: %v", err)
	}

	workDir := t.TempDir()
	certsDir := filepath.Join(workDir, "certs")
	tmpDir := filepath.Join(workDir, "tmp")
	if err := os.MkdirAll(certsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		t.Fatal(err)
	}

	runEnsure := func() string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "bash", "-euo", "pipefail", "-c",
			`source "$1"; certs_dir="$2"; tmp_dir="$3"; ensure_certs; printf 'regen_pg=%d\n' "$regenerated_postgres_cert"`,
			"_", setupScript, certsDir, tmpDir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("ensure_certs failed: %v\n%s", err, out)
		}
		return string(out)
	}

	certSerial := func(name string) string {
		t.Helper()
		certs, err := tlsroots.ReadCertificates(filepath.Join(certsDir, name+".crt"))
		if err != nil || len(certs) != 1 {
			t.Fatalf("read cert %s: len=%d err=%v", name, len(certs), err)
		}
		return certs[0].SerialNumber.Text(16)
	}

	firstOut := runEnsure()
	if !strings.Contains(firstOut, "regen_pg=1") {
		t.Fatalf("first run output = %q, want regen_pg=1", firstOut)
	}
	caSerial1 := certSerial("ca")
	serverSerial1 := certSerial("server")
	pgSerial1 := certSerial("postgres")

	secondOut := runEnsure()
	if !strings.Contains(secondOut, "regen_pg=0") {
		t.Fatalf("second run output = %q, want regen_pg=0", secondOut)
	}
	if certSerial("ca") != caSerial1 || certSerial("server") != serverSerial1 || certSerial("postgres") != pgSerial1 {
		t.Fatal("fresh certs were unexpectedly regenerated on second run")
	}

	shortPKI := generateShortLivedCert(t, time.Hour)
	copyTestFile(t, shortPKI.certFile, filepath.Join(certsDir, "server.crt"), 0o644)
	copyTestFile(t, shortPKI.keyFile, filepath.Join(certsDir, "server.key"), 0o600)

	thirdOut := runEnsure()
	if !strings.Contains(thirdOut, "regen_pg=0") {
		t.Fatalf("leaf renewal run output = %q, want regen_pg=0", thirdOut)
	}
	if certSerial("ca") != caSerial1 || certSerial("postgres") != pgSerial1 {
		t.Fatal("leaf expiry unexpectedly rotated CA or postgres cert")
	}
	renewedServer, err := tlsroots.ReadCertificates(filepath.Join(certsDir, "server.crt"))
	if err != nil || len(renewedServer) != 1 {
		t.Fatalf("read renewed server.crt: %v", err)
	}
	if time.Until(renewedServer[0].NotAfter) < 25*24*time.Hour {
		t.Fatalf("expiring server.crt was not renewed: NotAfter=%v", renewedServer[0].NotAfter)
	}

	copyTestFile(t, shortPKI.caFile, filepath.Join(certsDir, "ca.crt"), 0o644)
	fourthOut := runEnsure()
	if !strings.Contains(fourthOut, "regen_pg=1") {
		t.Fatalf("CA renewal run output = %q, want regen_pg=1", fourthOut)
	}
	if certSerial("ca") == caSerial1 || certSerial("postgres") == pgSerial1 {
		t.Fatal("expiring CA did not rotate CA and leaf certs")
	}
	renewedCA, err := tlsroots.ReadCertificates(filepath.Join(certsDir, "ca.crt"))
	if err != nil || len(renewedCA) != 1 || time.Until(renewedCA[0].NotAfter) < 25*24*time.Hour {
		t.Fatalf("expiring ca.crt was not renewed: err=%v", err)
	}
}

func generateShortLivedCert(t *testing.T, lifetime time.Duration) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now().UTC()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(901),
		Subject:               pkix.Name{CommonName: "short-lived-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(lifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(902),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(lifetime),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}

	caFile := filepath.Join(dir, "ca.crt")
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	writePEM(t, caFile, "CERTIFICATE", caDER, 0o644)
	writePEM(t, certFile, "CERTIFICATE", leafDER, 0o644)
	writePEM(t, keyFile, "EC PRIVATE KEY", leafKeyDER, 0o600)
	return testPKI{caFile: caFile, certFile: certFile, keyFile: keyFile}
}

func copyTestFile(t *testing.T, src, dst string, mode os.FileMode) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, data, mode); err != nil {
		t.Fatal(err)
	}
}
