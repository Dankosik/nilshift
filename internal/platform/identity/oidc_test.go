package identity_test

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
)

func TestIDBindingRejectsSerialization(t *testing.T) {
	t.Parallel()
	login := identity.IDBinding{ClientID: "web", Nonce: "nonce-marker", AccessToken: "token-marker"}
	for _, value := range []any{login, &login} {
		data, err := json.Marshal(value)
		if err == nil || strings.Contains(string(data), "marker") || strings.Contains(err.Error(), "marker") {
			t.Fatalf("unsafe serialization of %T", value)
		}
	}
}

func TestVerifyLoginIDBindsNonceAtHashAndAlgorithms(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	rsaKey := iss.Key
	ecKey := bearertest.NewECDSAKey(t, "ec")
	edKey := bearertest.NewEdDSAKey(t, "ed")
	iss.PublishKeys(rsaKey.Public, ecKey.Public, edKey.Public)
	trust := iss.Trust(t, func(c *identity.Config) {
		c.ClockSkew = 5 * time.Second
		c.AllowedAlgs = []string{"RS256", "ES256", "EdDSA"}
	})

	sha256AtHash := func(tok string) string {
		sum := sha256.Sum256([]byte(tok))
		return base64.RawURLEncoding.EncodeToString(sum[:len(sum)/2])
	}
	sha512AtHash := func(tok string) string {
		sum := sha512.Sum512([]byte(tok))
		return base64.RawURLEncoding.EncodeToString(sum[:len(sum)/2])
	}

	for _, tc := range []struct {
		name   string
		key    bearertest.Key
		typ    string
		atHash string
	}{
		{"rs256_jwt", rsaKey, "JWT", sha256AtHash("access")},
		{"rs256_no_typ", rsaKey, "", sha256AtHash("access")},
		{"es256", ecKey, "JWT", sha256AtHash("access")},
		{"eddsa", edKey, "JWT", sha512AtHash("access")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := iss.Claims("JWT")
			c["azp"] = "web"
			c["at_hash"] = tc.atHash
			id, err := trust.VerifyLoginID(t.Context(), tc.key.Sign(t, tc.typ, c), identity.IDBinding{
				ClientID: "web", Nonce: "nonce", AccessToken: "access",
			})
			if err != nil || id.Subject != "user" || id.SID != "session" || id.Issuer != iss.URL {
				t.Fatalf("%s VerifyLoginID = (%+v, %v)", tc.name, id, err)
			}
		})
	}

	c := iss.Claims("JWT")
	c["azp"] = "web"
	c["at_hash"] = sha256AtHash("access")
	check := func(nonce, access string, want error) {
		t.Helper()
		id, err := trust.VerifyLoginID(t.Context(), rsaKey.Sign(t, "JWT", c), identity.IDBinding{
			ClientID: "web", Nonce: nonce, AccessToken: access,
		})
		if !errors.Is(err, want) || (want == nil && id.Subject != "user") || (want != nil && id != (identity.Principal{})) {
			t.Fatalf("VerifyLoginID = (%+v, %v), want %v", id, err, want)
		}
	}
	check("nonce", "access", nil)
	check("different", "access", identity.ErrInvalid)
	check("nonce", "another-access", identity.ErrInvalid)
	check("nonce", "", identity.ErrInvalid)
	c["at_hash"] = sha256AtHash("")
	check("nonce", "", identity.ErrInvalid)
	c["at_hash"] = sha256AtHash("access")

	for _, badHash := range []any{nil, "", 123} {
		bad := iss.Claims("JWT")
		bad["at_hash"] = badHash
		if _, err := trust.VerifyLoginID(t.Context(), rsaKey.Sign(t, "JWT", bad), identity.IDBinding{
			ClientID: "web", Nonce: "nonce", AccessToken: "access",
		}); !errors.Is(err, identity.ErrInvalid) {
			t.Fatalf("at_hash=%v returned %v, want ErrInvalid", badHash, err)
		}
	}
	emptyNonce := iss.Claims("JWT")
	emptyNonce["nonce"] = ""
	if _, err := trust.VerifyLoginID(t.Context(), rsaKey.Sign(t, "JWT", emptyNonce), identity.IDBinding{
		ClientID: "web", Nonce: "", AccessToken: "access",
	}); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("empty nonce returned %v, want ErrInvalid", err)
	}
	delete(c, "nonce")
	check("nonce", "access", identity.ErrInvalid)
}

func TestVerifyLoginIDAndLogoutRejectMisdirectedOrUnverifiedTokens(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := iss.Key
	other := bearertest.NewRSAKey(t, key.Public.KeyID)
	trust := iss.Trust(t, func(c *identity.Config) { c.ClockSkew = 5 * time.Second })

	rejectLogin := func(t *testing.T, raw string) {
		t.Helper()
		id, err := trust.VerifyLoginID(t.Context(), raw, identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"})
		if !errors.Is(err, identity.ErrInvalid) || errors.Is(err, identity.ErrExpired) || id != (identity.Principal{}) {
			t.Fatalf("expected plain ErrInvalid, got (%+v, %v)", id, err)
		}
	}
	rejectLogout := func(t *testing.T, raw string) {
		t.Helper()
		id, err := trust.VerifyLogout(t.Context(), raw, "web")
		if !errors.Is(err, identity.ErrInvalid) || errors.Is(err, identity.ErrExpired) || id != (identity.Principal{}) {
			t.Fatalf("expected plain ErrInvalid, got (%+v, %v)", id, err)
		}
	}

	t.Run("login_id", func(t *testing.T) {
		t.Parallel()
		withinSkew := iss.Claims("JWT")
		withinSkew["exp"] = iss.Clock.Load() - 4
		withinSkew["iat"] = iss.Clock.Load() + 5
		withinSkew["nbf"] = iss.Clock.Load() + 5
		if id, err := trust.VerifyLoginID(t.Context(), key.Sign(t, "JWT", withinSkew), identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}); err != nil || id.SID != "session" {
			t.Fatalf("expected token within clock skew to pass, got (%+v, %v)", id, err)
		}
		emptyType := key.SignWithHeaders(t, map[jose.HeaderKey]any{jose.HeaderType: ""}, iss.Claims("JWT"))
		if id, err := trust.VerifyLoginID(t.Context(), emptyType, identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}); err != nil || id.SID != "session" {
			t.Fatalf("login with empty typ = (%+v, %v)", id, err)
		}
		rejectLogin(t, other.Sign(t, "JWT", iss.Claims("JWT")))
		rejectLogin(t, key.Sign(t, "at+jwt", iss.Claims("JWT")))
		rejectLogin(t, key.SignWithHeaders(t, map[jose.HeaderKey]any{jose.HeaderType: 1}, iss.Claims("JWT")))
		rejectLogin(t, key.Sign(t, "logout+jwt", iss.Claims("logout+jwt")))
		rejectLogin(t, "malformed")
		zeroTime := iss.Claims("JWT")
		zeroTime["iat"] = 0
		rejectLogin(t, key.Sign(t, "JWT", zeroTime))
		wrongName := iss.Claims("JWT")
		wrongName["SUB"] = wrongName["sub"]
		delete(wrongName, "sub")
		rejectLogin(t, key.Sign(t, "JWT", wrongName))
		for _, name := range []string{"iat", "exp", "iss", "aud", "sid"} {
			c := iss.Claims("JWT")
			delete(c, name)
			rejectLogin(t, key.Sign(t, "JWT", c))
		}
		for _, name := range []string{"sub", "sid", "azp"} {
			c := iss.Claims("JWT")
			c[name] = []string{"web"}
			rejectLogin(t, key.Sign(t, "JWT", c))
		}
		for name, value := range map[string]any{
			"iss": iss.URL + "/another", "aud": []string{"web", "other"}, "azp": "other",
			"iat": iss.Clock.Load() + 10, "exp": iss.Clock.Load() - 5, "nbf": iss.Clock.Load() + 10, "sid": "session\u2003id", "sub": "",
		} {
			c := iss.Claims("JWT")
			c[name] = value
			rejectLogin(t, key.Sign(t, "JWT", c))
		}
	})

	t.Run("logout", func(t *testing.T) {
		t.Parallel()
		withinSkew := iss.Claims("logout+jwt")
		withinSkew["exp"] = iss.Clock.Load() - 4
		withinSkew["iat"] = iss.Clock.Load() + 5
		withinSkew["nbf"] = iss.Clock.Load() + 5
		if id, err := trust.VerifyLogout(t.Context(), key.Sign(t, "logout+jwt", withinSkew), "web"); err != nil || id.SID != "session" {
			t.Fatalf("expected logout token within clock skew to pass, got (%+v, %v)", id, err)
		}
		sessionOnly := iss.Claims("logout+jwt")
		delete(sessionOnly, "sub")
		if id, err := trust.VerifyLogout(t.Context(), key.Sign(t, "logout+jwt", sessionOnly), "web"); err != nil || id.SID != "session" || id.Subject != "" {
			t.Fatalf("session-only logout = (%+v, %v)", id, err)
		}
		rejectLogout(t, other.Sign(t, "logout+jwt", iss.Claims("logout+jwt")))
		rejectLogout(t, key.Sign(t, "at+jwt", iss.Claims("logout+jwt")))
		rejectLogout(t, key.Sign(t, "JWT", iss.Claims("JWT")))
		wrongCase := iss.Claims("logout+jwt")
		wrongCase["SID"] = wrongCase["sid"]
		delete(wrongCase, "sid")
		rejectLogout(t, key.Sign(t, "logout+jwt", wrongCase))
		for _, name := range []string{"events", "jti", "sid"} {
			c := iss.Claims("logout+jwt")
			delete(c, name)
			rejectLogout(t, key.Sign(t, "logout+jwt", c))
		}
		for name, value := range map[string]any{
			"exp": iss.Clock.Load() - 5, "azp": "other", "nonce": nil, "jti": " ", "sid": " ", "sub": nil,
			"events": map[string]any{"http://schemas.openid.net/event/backchannel-logout": nil},
		} {
			c := iss.Claims("logout+jwt")
			c[name] = value
			rejectLogout(t, key.Sign(t, "logout+jwt", c))
		}
		for _, nonceVal := range []any{"", "value"} {
			c := iss.Claims("logout+jwt")
			c["nonce"] = nonceVal
			rejectLogout(t, key.Sign(t, "logout+jwt", c))
		}
	})
}

func TestVerifyPreservesUnavailableOnJWKSOutage(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := iss.Key
	iss.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	trust := iss.Trust(t)
	if _, err := trust.VerifyLogout(t.Context(), key.Sign(t, "", iss.Claims("logout+jwt")), "web"); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("logout without typ during JWKS outage = %v, want ErrInvalid", err)
	}
	profile := identity.Profile{ClientID: "web", Audience: "api"}
	if _, err := trust.Access(t.Context(), key.Sign(t, "", iss.Claims("at+jwt")), profile); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("access without typ during JWKS outage = %v, want ErrInvalid", err)
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Fatal("missing token type triggered key resolution")
	}
	if _, err := trust.VerifyLoginID(t.Context(), key.Sign(t, "JWT", iss.Claims("JWT")), identity.IDBinding{
		ClientID: "web", Nonce: "nonce", AccessToken: "access",
	}); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("VerifyLoginID during JWKS outage = %v, want ErrUnavailable", err)
	}
	if _, err := trust.VerifyLogout(t.Context(), key.Sign(t, "logout+jwt", iss.Claims("logout+jwt")), "web"); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("VerifyLogout during JWKS outage = %v, want ErrUnavailable", err)
	}
}
