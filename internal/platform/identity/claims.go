package identity

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math/big"
	"time"

	"github.com/go-jose/go-jose/v4/jwt"
)

type tokenClaims struct {
	Issuer          string         `json:"iss"`
	Audience        jwt.Audience   `json:"aud"`
	Expires         jsontext.Value `json:"exp"`
	Issued          jsontext.Value `json:"iat"`
	NotBefore       jsontext.Value `json:"nbf"`
	Subject         jsontext.Value `json:"sub"`
	TokenID         jsontext.Value `json:"jti"`
	ClientID        jsontext.Value `json:"client_id"`
	SessionID       jsontext.Value `json:"sid"`
	AuthorizedParty jsontext.Value `json:"azp"`
	Scope           jsontext.Value `json:"scope"`
	Nonce           jsontext.Value `json:"nonce"`
	AccessHash      jsontext.Value `json:"at_hash"`
	Events          jsontext.Value `json:"events"`

	payload []byte
}

func (t *Trust) verifyClaims(ctx context.Context, raw, tokenType, audience string) (*tokenClaims, error) {
	payload, err := t.verifyJWS(ctx, raw, tokenType)
	if err != nil {
		return nil, err
	}
	var claims tokenClaims
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Issuer != t.cfg.Issuer ||
		len(claims.Audience) != 1 || claims.Audience[0] != audience {
		return nil, ErrInvalid
	}
	claims.payload = payload
	return &claims, nil
}

func stringClaim(raw jsontext.Value) string {
	var s string
	if raw.Kind() != '"' || json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return s
}

func timeClaim(raw jsontext.Value) (time.Time, bool) {
	if raw.Kind() != '0' {
		return time.Time{}, false
	}
	seconds, ok := new(big.Rat).SetString(string(raw))
	if !ok {
		return time.Time{}, false
	}
	ns := new(big.Int).Mul(seconds.Num(), big.NewInt(int64(time.Second)))
	ns.Quo(ns, seconds.Denom())
	if !ns.IsInt64() {
		return time.Time{}, false
	}
	return time.Unix(0, ns.Int64()), true
}

func (claims *tokenClaims) validateTimes(now time.Time, skew time.Duration) (time.Time, error) {
	exp, ok := timeClaim(claims.Expires)
	if !ok {
		return time.Time{}, ErrInvalid
	}
	latest := now.Add(skew)
	iat, ok := timeClaim(claims.Issued)
	if !ok || iat.Unix() <= 0 || latest.Before(iat) {
		return time.Time{}, ErrInvalid
	}
	if claims.NotBefore != nil {
		if nbf, ok := timeClaim(claims.NotBefore); !ok || latest.Before(nbf) {
			return time.Time{}, ErrInvalid
		}
	}
	if !now.Before(exp.Add(skew)) {
		return time.Time{}, ErrExpired
	}
	return exp, nil
}
