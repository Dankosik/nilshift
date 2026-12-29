package identity

import (
	"context"
	"crypto/subtle"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"

	"github.com/coreos/go-oidc/v3/oidc"
)

const backchannelLogoutEvent = "http://schemas.openid.net/event/backchannel-logout"

type Principal struct {
	Issuer  string
	Subject string
	SID     string
}

func (Principal) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type IDBinding struct {
	ClientID    string
	Nonce       string
	AccessToken string
}

func (IDBinding) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type verifiedPayloadKeySet []byte

func (p verifiedPayloadKeySet) VerifySignature(context.Context, string) ([]byte, error) {
	return p, nil
}

func (t *Trust) VerifyLoginID(ctx context.Context, raw string, want IDBinding) (Principal, error) {
	if !t.initialized() {
		return Principal{}, ErrUnavailable
	}
	if !ValidStrictName(want.ClientID) || want.Nonce == "" {
		return Principal{}, ErrInvalid
	}
	claims, err := t.verifyOIDC(ctx, raw, loginJWTType, want.ClientID)
	if err != nil {
		return Principal{}, err
	}
	sub, sid := stringClaim(claims.Subject), stringClaim(claims.SessionID)
	nonce := stringClaim(claims.Nonce)
	if !ValidStrictName(sub) || !ValidStrictName(sid) ||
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

func (t *Trust) VerifyLogout(ctx context.Context, raw, clientID string) (Principal, error) {
	if !t.initialized() {
		return Principal{}, ErrUnavailable
	}
	if !ValidStrictName(clientID) {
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
	if !ValidStrictName(stringClaim(claims.TokenID)) || !ValidStrictName(sid) {
		return Principal{}, ErrInvalid
	}
	if claims.Subject != nil && !ValidStrictName(sub) {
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
