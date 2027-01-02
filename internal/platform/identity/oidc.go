package identity

import (
	"context"
	"crypto/subtle"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"

	"github.com/coreos/go-oidc/v3/oidc"

	"example.com/backend/internal/platform/service/strict"
)

const backchannelLogoutEvent = "http://schemas.openid.net/event/backchannel-logout"

// Principal identifies an authenticated OIDC user session across issuer,
// subject, and provider session ID.
type Principal struct {
	Issuer  string
	Subject string
	SID     string
}

// LogValue redacts Principal from structured logs.
func (Principal) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// IDBinding supplies the expected OIDC client, nonce, and optional access token
// bound to a login ID token passed to Trust.VerifyLoginID.
type IDBinding struct {
	ClientID    string
	Nonce       string
	AccessToken string
}

// String redacts IDBinding.
func (IDBinding) String() string { return "[redacted]" }

// GoString redacts IDBinding.
func (IDBinding) GoString() string { return "identity.IDBinding{[redacted]}" }

// LogValue redacts IDBinding from structured logs.
func (IDBinding) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// MarshalText refuses serialization so IDBinding secrets cannot leak into text formats.
func (IDBinding) MarshalText() ([]byte, error) {
	return nil, errors.New("ID binding cannot be marshaled")
}

type verifiedPayloadKeySet []byte

func (p verifiedPayloadKeySet) VerifySignature(context.Context, string) ([]byte, error) {
	return p, nil
}

// VerifyLoginID validates an OIDC login ID token (typ empty or JWT) for
// want.ClientID, checking single audience, optional azp, time bounds, required
// sub and sid, constant-time nonce match, and at_hash against want.AccessToken
// whenever at_hash is present.
func (t *Trust) VerifyLoginID(ctx context.Context, raw string, want IDBinding) (Principal, error) {
	if !t.initialized() {
		return Principal{}, ErrUnavailable
	}
	if !strict.CleanToken(want.ClientID) || want.Nonce == "" {
		return Principal{}, ErrInvalid
	}
	claims, err := t.verifyOIDC(ctx, raw, loginJWTType, want.ClientID)
	if err != nil {
		return Principal{}, err
	}
	sub, sid := stringClaim(claims.Subject), stringClaim(claims.SessionID)
	nonce := stringClaim(claims.Nonce)
	if !strict.CleanToken(sub) || !strict.CleanToken(sid) ||
		subtle.ConstantTimeCompare([]byte(nonce), []byte(want.Nonce)) != 1 {
		return Principal{}, ErrInvalid
	}
	if claims.AccessHash != nil {
		tok, err := oidc.NewVerifier(t.cfg.Issuer, verifiedPayloadKeySet(claims.payload), &oidc.Config{
			ClientID:             want.ClientID,
			SupportedSigningAlgs: t.cfg.AllowedAlgs,
			SkipExpiryCheck:      true,
		}).Verify(ctx, raw)
		if err != nil || want.AccessToken == "" || tok.AccessTokenHash != stringClaim(claims.AccessHash) ||
			tok.VerifyAccessToken(want.AccessToken) != nil {
			return Principal{}, ErrInvalid
		}
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

// VerifyLogout validates an OIDC backchannel logout token (typ logout+jwt) for
// clientID, rejecting any nonce claim and requiring jti, sid, and the
// backchannel-logout event object. Subject may be omitted if clean when present.
func (t *Trust) VerifyLogout(ctx context.Context, raw, clientID string) (Principal, error) {
	if !t.initialized() {
		return Principal{}, ErrUnavailable
	}
	if !strict.CleanToken(clientID) {
		return Principal{}, ErrInvalid
	}
	claims, err := t.verifyOIDC(ctx, raw, logoutJWTType, clientID)
	if err != nil {
		return Principal{}, err
	}
	if claims.Nonce != nil {
		return Principal{}, ErrInvalid
	}
	sub, sid := stringClaim(claims.Subject), stringClaim(claims.SessionID)
	if !strict.CleanToken(stringClaim(claims.TokenID)) || !strict.CleanToken(sid) {
		return Principal{}, ErrInvalid
	}
	if claims.Subject != nil && !strict.CleanToken(sub) {
		return Principal{}, ErrInvalid
	}
	var events map[string]jsontext.Value
	if json.Unmarshal(claims.Events, &events) != nil || events[backchannelLogoutEvent].Kind() != '{' {
		return Principal{}, ErrInvalid
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

func (t *Trust) verifyOIDC(ctx context.Context, raw, tokenType, clientID string) (*tokenClaims, error) {
	claims, err := t.verifyClaims(ctx, raw, tokenType, clientID)
	if err != nil {
		return nil, err
	}
	if claims.AuthorizedParty != nil && stringClaim(claims.AuthorizedParty) != clientID {
		return nil, ErrInvalid
	}
	if _, err := claims.validateTimes(t.cfg.Now(), t.cfg.ClockSkew); err != nil {
		return nil, ErrInvalid
	}
	return claims, nil
}
