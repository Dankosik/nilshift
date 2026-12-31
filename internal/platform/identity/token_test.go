package identity_test

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
)

func TestVerifiedSubjectBindsOnlySignedAccess(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	trust := issuer.Trust(t)
	profile := identity.Profile{ClientID: "web", Audience: "orders"}
	raw := issuer.AccessToken(t, profile, "alice", "orders.read")
	subject, err := trust.VerifySubject(t.Context(), raw, profile)
	if err != nil {
		t.Fatal(err)
	}
	ctx := subject.Context(t.Context())
	caller, ok := identity.Caller(ctx)
	if !ok || caller.Subject != "alice" || caller.Scope != "orders.read" {
		t.Fatal("verified subject lost its signed access")
	}
	token, ok := identity.SubjectTokenFromContext(ctx)
	if !ok || token.Raw() != raw || token.Access() != caller {
		t.Fatal("delegation received a different subject")
	}
	if text := fmt.Sprintf("%v %+v %#v", token, token, token); strings.Contains(text, raw) || strings.Contains(text, "alice") {
		t.Fatal("formatted subject contains private data")
	}
	if _, err := json.Marshal(token); err == nil {
		t.Fatal("subject token serialized")
	}
	profile.Audience = "other"
	denied, err := trust.VerifySubject(ctx, raw, profile)
	if !errors.Is(err, identity.ErrInvalid) || denied.Raw() != "" {
		t.Fatal("wrong audience retained a credential")
	}
	if _, ok := identity.Caller(denied.Context(ctx)); ok {
		t.Fatal("invalid subject retained a caller")
	}
}

func TestAccessRejectsAmbiguousSignedFields(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "key")
	iss.PublishKeys(key.Public)
	trust := iss.Trust(t)
	rsaPriv, ok := key.Private.(*rsa.PrivateKey)
	if !ok {
		t.Fatal("expected RSA key")
	}
	c, err := json.Marshal(iss.Claims("at+jwt"))
	if err != nil {
		t.Fatal(err)
	}
	const header = `{"typ":"at+jwt","kid":"key","alg":"RS256"}`
	for _, tt := range []struct {
		header, claims string
	}{
		{`{"typ":"at+jwt","alg":"RS256"}`, string(c)},
		{`{"typ":"JWT",` + header[1:], string(c)},
		{`{"extra":"` + "\xff" + `",` + header[1:], string(c)},
		{header, `{"sub":"other",` + string(c[1:])},
		{`{"jwk":{},` + header[1:], string(c)},
		{`{"jku":"https://attacker.example/jwks",` + header[1:], string(c)},
		{`{"x5u":"https://attacker.example/cert.pem",` + header[1:], string(c)},
		{`{"crit":["b64"],` + header[1:], string(c)},
	} {
		encode := base64.RawURLEncoding.EncodeToString
		message := encode([]byte(tt.header)) + "." + encode([]byte(tt.claims))
		sum := sha256.Sum256([]byte(message))
		sig, err := rsa.SignPKCS1v15(rand.Reader, rsaPriv, crypto.SHA256, sum[:])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := trust.Access(t.Context(), message+"."+encode(sig), identity.Profile{ClientID: "web", Audience: "api"}); !errors.Is(err, identity.ErrInvalid) {
			t.Errorf("ambiguous token accepted, error %v", err)
		}
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Error("ambiguous fields triggered key resolution")
	}
}

func TestAccessSupportsMultiAlgorithmAndThumbprintHeaders(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	rsaKey := bearertest.NewRSAKey(t, "rsa-1")
	ecKey := bearertest.NewECDSAKey(t, "ec-1")
	edKey := bearertest.NewEdDSAKey(t, "ed-1")
	iss.PublishKeys(rsaKey.Public, ecKey.Public, edKey.Public)
	trust := iss.Trust(t, func(c *identity.Config) { c.AllowedAlgs = []string{"RS256", "ES256", "EdDSA"} })
	p := identity.Profile{ClientID: "web", Audience: "api"}

	for _, tc := range []struct {
		name    string
		key     bearertest.Key
		headers map[jose.HeaderKey]any
	}{
		{
			name: "rs256_with_x5t",
			key:  rsaKey,
			headers: map[jose.HeaderKey]any{
				jose.HeaderType: "at+jwt",
				"x5t":           "abc123thumbprint",
				"x5t#S256":      "sha256thumbprint",
			},
		},
		{
			name: "es256",
			key:  ecKey,
			headers: map[jose.HeaderKey]any{
				jose.HeaderType: "at+jwt",
				"x5t#S256":      "ec-thumbprint",
			},
		},
		{
			name: "eddsa",
			key:  edKey,
			headers: map[jose.HeaderKey]any{
				jose.HeaderType: "at+jwt",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tok := tc.key.SignWithHeaders(t, tc.headers, iss.Claims("at+jwt"))
			got, err := trust.Access(t.Context(), tok, p)
			if err != nil || got.Subject != "user" || !got.HasScope("create") {
				t.Fatalf("%s Access = (%+v, %v)", tc.name, got, err)
			}
		})
	}
}

func TestSigningKeyAlgorithmMetadata(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "web", Audience: "api"}
	rsaKey := bearertest.NewRSAKey(t, "rsa")
	edKey := bearertest.NewEdDSAKey(t, "ed")
	for _, k := range []bearertest.Key{rsaKey, bearertest.NewECDSAKey(t, "ec"), edKey} {
		pub := k.Public
		pub.Algorithm = ""
		iss.PublishKeys(pub)
		token := k.Sign(t, "at+jwt", iss.Claims("at+jwt"))
		pinned := iss.Trust(t, func(c *identity.Config) { c.AllowedAlgs = []string{string(k.Alg)} })
		if _, err := pinned.Access(t.Context(), token, profile); err != nil {
			t.Errorf("key %q without algorithm rejected: %v", pub.KeyID, err)
		}
		if k.Alg != jose.RS256 {
			if err := iss.Trust(t).Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
				t.Errorf("default accepted %s: %v", k.Alg, err)
			}
		} else {
			multi := iss.Trust(t, func(c *identity.Config) { c.AllowedAlgs = []string{"RS256", "RS512"} })
			if err := multi.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
				t.Errorf("ambiguous RSA algorithm accepted: %v", err)
			}
		}
	}
	inconsistent := edKey.Public
	inconsistent.Algorithm = "RS256"
	iss.PublishKeys(inconsistent)
	if err := iss.Trust(t).Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("mismatched key type and algorithm: %v", err)
	}

	pub := rsaKey.Public
	pub.Algorithm = "RS512"
	iss.PublishKeys(pub)
	trust := iss.Trust(t, func(c *identity.Config) { c.AllowedAlgs = []string{"RS256", "RS512"} })
	token := rsaKey.Sign(t, "at+jwt", iss.Claims("at+jwt"))
	if _, err := trust.Access(t.Context(), token, profile); !errors.Is(err, identity.ErrInvalid) {
		t.Errorf("conflicting key and token algorithms: %v", err)
	}
}

func TestAccessClockSkewLeeway(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	iss.Clock.Store(1_800_000_000)
	key := bearertest.NewRSAKey(t, "key")
	iss.PublishKeys(key.Public)
	p := identity.Profile{ClientID: "web", Audience: "api"}

	t.Run("default_30s", func(t *testing.T) {
		t.Parallel()
		trust := iss.Trust(t)
		if trust.ClockSkew() != 30*time.Second {
			t.Fatalf("default ClockSkew = %v, want 30s", trust.ClockSkew())
		}
		now := iss.Clock.Load()
		for raw, expiry := range map[string]time.Time{
			"2147483648.123456789":   time.Unix(2147483648, 123456789),
			"1.800000600000000001e9": time.Unix(1800000600, 1),
		} {
			exact := iss.Claims("at+jwt")
			exact["exp"] = jsontext.Value(raw)
			got, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", exact), p)
			if err != nil || !got.ExpiresAt.Equal(expiry) {
				t.Errorf("exp %s = %v, %v, want %v", raw, got.ExpiresAt, err, expiry)
			}
		}
		withinExp := iss.Claims("at+jwt")
		withinExp["exp"] = float64(now) - 29.5
		got, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", withinExp), p)
		if err != nil || !got.ExpiresAt.Equal(time.Unix(now-30, 500_000_000)) {
			t.Fatalf("fractional expiry within skew = (%v, %v)", got.ExpiresAt, err)
		}
		pastExp := iss.Claims("at+jwt")
		pastExp["exp"] = now - 30
		if _, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", pastExp), p); !errors.Is(err, identity.ErrExpired) {
			t.Fatalf("exp at 30s boundary = %v, want ErrExpired", err)
		}
		withinIAT := iss.Claims("at+jwt")
		withinIAT["iat"] = now + 30
		withinIAT["nbf"] = now + 30
		if _, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", withinIAT), p); err != nil {
			t.Fatalf("iat/nbf within 30s skew rejected: %v", err)
		}
		pastIAT := iss.Claims("at+jwt")
		pastIAT["iat"] = now + 31
		if _, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", pastIAT), p); !errors.Is(err, identity.ErrInvalid) {
			t.Fatalf("iat beyond 30s skew = %v, want ErrInvalid", err)
		}
	})

	t.Run("custom_5s", func(t *testing.T) {
		t.Parallel()
		trust := iss.Trust(t, func(c *identity.Config) { c.ClockSkew = 5 * time.Second })
		now := iss.Clock.Load()
		within := iss.Claims("at+jwt")
		within["exp"] = now - 4
		if _, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", within), p); err != nil {
			t.Fatalf("exp within 5s skew rejected: %v", err)
		}
		past := iss.Claims("at+jwt")
		past["exp"] = now - 5
		if _, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", past), p); !errors.Is(err, identity.ErrExpired) {
			t.Fatalf("exp at 5s boundary = %v, want ErrExpired", err)
		}
	})
}

func TestAccessDistinguishesExpiredFromInvalid(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "key")
	iss.PublishKeys(key.Public)
	trust := iss.Trust(t, func(c *identity.Config) {
		c.ClockSkew = 5 * time.Second
		c.AllowedAlgs = []string{"RS256"}
	})
	p := identity.Profile{ClientID: "web", Audience: "api"}

	claims := iss.Claims("at+jwt")
	claims["aud"] = []string{"api"}
	claims["scope"] = "!read~"
	for _, typ := range []string{"at+jwt", "application/at+jwt", "at+JWT"} {
		if got, err := trust.Access(t.Context(), key.Sign(t, typ, claims), p); err != nil || !got.HasScope("!read~") {
			t.Fatalf("%s single audience access = (%+v, %v)", typ, got, err)
		}
	}

	minimal := iss.Claims("at+jwt")
	delete(minimal, "scope")
	delete(minimal, "sid")
	got, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", minimal), p)
	if err != nil || got.HasScope("") || got.HasScope("create") || got.Subject != "user" || got.ExpiresAt.Unix() != iss.Clock.Load()+600 {
		t.Fatalf("minimal access = (%+v, %v)", got, err)
	}
	minimal["exp"] = iss.Clock.Load() - 5
	if a, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", minimal), p); !errors.Is(err, identity.ErrExpired) || a != (identity.Access{}) {
		t.Fatalf("expired access = (%+v, %v), want ErrExpired", a, err)
	}

	for name, mutate := range map[string]func(map[string]any){
		"wrong_iss":     func(c map[string]any) { c["iss"] = iss.URL + "/other" },
		"wrong_aud":     func(c map[string]any) { c["aud"] = "other" },
		"multi_aud":     func(c map[string]any) { c["aud"] = []string{"api", "other"} },
		"missing_exp":   func(c map[string]any) { delete(c, "exp") },
		"missing_iat":   func(c map[string]any) { delete(c, "iat") },
		"zero_iat":      func(c map[string]any) { c["iat"] = 0 },
		"future_iat":    func(c map[string]any) { c["iat"] = iss.Clock.Load() + 10 },
		"future_nbf":    func(c map[string]any) { c["nbf"] = iss.Clock.Load() + 10 },
		"null_nbf":      func(c map[string]any) { c["nbf"] = nil },
		"overflow_nbf":  func(c map[string]any) { c["nbf"] = jsontext.Value("1e400") },
		"wrong_client":  func(c map[string]any) { c["client_id"] = "other" },
		"wrong_azp":     func(c map[string]any) { c["azp"] = "other" },
		"invalid_sub":   func(c map[string]any) { c["sub"] = " " },
		"blank_jti":     func(c map[string]any) { c["jti"] = " " },
		"empty_sid":     func(c map[string]any) { c["sid"] = "" },
		"null_sid":      func(c map[string]any) { c["sid"] = nil },
		"null_azp":      func(c map[string]any) { c["azp"] = nil },
		"null_scope":    func(c map[string]any) { c["scope"] = nil },
		"empty_scope":   func(c map[string]any) { c["scope"] = "" },
		"array_scope":   func(c map[string]any) { c["scope"] = []string{"read"} },
		"numeric_jti":   func(c map[string]any) { c["jti"] = 1 },
		"blank_sid":     func(c map[string]any) { c["sid"] = " " },
		"invalid_scope": func(c map[string]any) { c["scope"] = "read\twrite" },
	} {
		t.Run("access_"+name, func(t *testing.T) {
			t.Parallel()
			c := iss.Claims("at+jwt")
			mutate(c)
			if a, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", c), p); !errors.Is(err, identity.ErrInvalid) || errors.Is(err, identity.ErrExpired) || a != (identity.Access{}) {
				t.Fatalf("%s Access = (%+v, %v), want plain ErrInvalid", name, a, err)
			}
			if name == "missing_exp" {
				return
			}
			c["exp"] = iss.Clock.Load() - 10
			if a, err := trust.Access(t.Context(), key.Sign(t, "at+jwt", c), p); !errors.Is(err, identity.ErrInvalid) || errors.Is(err, identity.ErrExpired) || a != (identity.Access{}) {
				t.Fatalf("expired+%s Access = (%+v, %v), want plain ErrInvalid", name, a, err)
			}
		})
	}

	if _, err := trust.Access(t.Context(), key.Sign(t, "JWT", iss.Claims("at+jwt")), p); !errors.Is(err, identity.ErrInvalid) || errors.Is(err, identity.ErrExpired) {
		t.Fatalf("JWT typ Access = %v, want plain ErrInvalid", err)
	}
	rawNoKID, err := key.SignRaw(jose.RS256, "", map[jose.HeaderKey]any{jose.HeaderType: "at+jwt"}, iss.Claims("at+jwt"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := trust.Access(t.Context(), rawNoKID, p); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("missing kid Access = %v, want ErrInvalid", err)
	}
	rawRS512, err := key.SignRaw(jose.RS512, key.Public.KeyID, map[jose.HeaderKey]any{jose.HeaderType: "at+jwt"}, iss.Claims("at+jwt"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := trust.Access(t.Context(), rawRS512, p); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("RS512 Access = %v, want ErrInvalid", err)
	}
}

func TestDelegatedAccessEnforcesAZPSIDAndAudience(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "key")
	iss.PublishKeys(key.Public)
	trust := iss.Trust(t, func(c *identity.Config) { c.ClockSkew = 5 * time.Second })
	p := identity.DelegatedProfile{DelegatorClientID: "portal-api", Audience: "invitations-rpc"}

	validClaims := func() map[string]any {
		c := iss.Claims("at+jwt")
		c["aud"] = "invitations-rpc"
		c["client_id"] = "portal-api"
		c["azp"] = "portal-api"
		c["sid"] = "user-session"
		return c
	}

	got, err := trust.DelegatedAccess(t.Context(), key.Sign(t, "at+jwt", validClaims()), p)
	if err != nil || got.Subject != "user" || got.ClientID != "portal-api" || got.SID != "user-session" || !got.HasScope("create") {
		t.Fatalf("valid delegated access = %+v, %v", got, err)
	}

	for _, badProfile := range []identity.DelegatedProfile{{}, {Audience: "invitations-rpc"}, {DelegatorClientID: "portal-api"}, {DelegatorClientID: " ", Audience: "invitations-rpc"}} {
		if _, err := trust.DelegatedAccess(t.Context(), key.Sign(t, "at+jwt", validClaims()), badProfile); !errors.Is(err, identity.ErrInvalid) {
			t.Fatalf("accepted invalid profile %+v: %v", badProfile, err)
		}
	}

	for name, mutate := range map[string]func(map[string]any){
		"missing_azp":     func(c map[string]any) { delete(c, "azp") },
		"wrong_azp":       func(c map[string]any) { c["azp"] = "other-api" },
		"wrong_client_id": func(c map[string]any) { c["client_id"] = "other-api" },
		"missing_sid":     func(c map[string]any) { delete(c, "sid") },
		"empty_sid":       func(c map[string]any) { c["sid"] = "" },
		"wrong_aud":       func(c map[string]any) { c["aud"] = "portal-api" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := validClaims()
			mutate(c)
			if a, err := trust.DelegatedAccess(t.Context(), key.Sign(t, "at+jwt", c), p); !errors.Is(err, identity.ErrInvalid) || a != (identity.Access{}) {
				t.Fatalf("%s = %+v, %v, want ErrInvalid", name, a, err)
			}
			c["exp"] = iss.Clock.Load() - 10
			if _, err := trust.DelegatedAccess(t.Context(), key.Sign(t, "at+jwt", c), p); !errors.Is(err, identity.ErrInvalid) || errors.Is(err, identity.ErrExpired) {
				t.Fatalf("expired+%s = %v, want plain ErrInvalid", name, err)
			}
		})
	}

	expired := validClaims()
	expired["exp"] = iss.Clock.Load() - 5
	if a, err := trust.DelegatedAccess(t.Context(), key.Sign(t, "at+jwt", expired), p); !errors.Is(err, identity.ErrExpired) || a != (identity.Access{}) {
		t.Fatalf("expired delegated access = %+v, %v, want ErrExpired", a, err)
	}
}

func TestDelegatedAccessRejectsWhitespaceInMatchingClientID(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t)
	const audience = "invitations rpc"
	const subject = "user one"
	for _, tc := range []struct {
		name     string
		clientID string
	}{
		{name: "ascii_space", clientID: "portal api"},
		{name: "unicode_space", clientID: "portal\u00a0api"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims := iss.Claims("at+jwt")
			claims["aud"], claims["sub"] = audience, subject
			claims["client_id"], claims["azp"] = tc.clientID, tc.clientID
			raw := iss.Sign(t, claims)
			delegated := identity.DelegatedProfile{DelegatorClientID: tc.clientID, Audience: audience}
			if got, err := trust.DelegatedAccess(t.Context(), raw, delegated); !errors.Is(err, identity.ErrInvalid) || got != (identity.Access{}) {
				t.Errorf("DelegatedAccess = (%+v, %v), want zero access and ErrInvalid", got, err)
			}
			direct := identity.Profile{ClientID: tc.clientID, Audience: audience}
			if got, err := trust.Access(t.Context(), raw, direct); err != nil || got.ClientID != tc.clientID || got.Subject != subject {
				t.Errorf("Access = (%+v, %v), want preserved client ID and subject", got, err)
			}
		})
	}
}
