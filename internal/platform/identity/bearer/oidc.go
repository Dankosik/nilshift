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
	payload, err := t.verifyJWS(ctx, raw, loginJWTType)
	if err != nil {
		return Principal{}, err
	}
	claims, ok := t.parseOIDCClaims(payload, want.ClientID)
	if !ok {
		return Principal{}, ErrInvalid
	}
	sub, sid := stringClaim(claims.Subject), stringClaim(claims.SessionID)
	nonce := stringClaim(claims.Nonce)
	if !ValidStrictName(sub) || !ValidStrictName(sid) ||
		subtle.ConstantTimeCompare([]byte(nonce), []byte(want.Nonce)) != 1 {
		return Principal{}, ErrInvalid
	}
	if claims.AccessHash != nil {
		tok, err := oidc.NewVerifier(t.cfg.Issuer, verifiedPayloadKeySet(payload), &oidc.Config{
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
	payload, err := t.verifyJWS(ctx, raw, logoutJWTType)
	if err != nil {
		return Principal{}, err
	}
	claims, ok := t.parseOIDCClaims(payload, clientID)
	if !ok || claims.Nonce != nil {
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

func (t *Trust) parseOIDCClaims(payload []byte, clientID string) (*tokenClaims, bool) {
	claims, ok := decodeBoundClaims(payload, t.cfg.Issuer, clientID)
	if !ok {
		return nil, false
	}
	if claims.AuthorizedParty != nil && stringClaim(claims.AuthorizedParty) != clientID {
		return nil, false
	}
	if _, err := evaluateClaimTimes(claims, t.cfg.Now(), t.cfg.ClockSkew); err != nil {
		return nil, false
	}
	return claims, true
}
