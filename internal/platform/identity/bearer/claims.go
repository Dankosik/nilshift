package identity

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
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
}

func decodeBoundClaims(payload []byte, issuer, audience string) (*tokenClaims, bool) {
	var claims tokenClaims
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Issuer != issuer ||
		len(claims.Audience) != 1 || claims.Audience[0] != audience {
		return nil, false
	}
	return &claims, true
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
	var n float64
	if err := json.Unmarshal(raw, &n); err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return time.Time{}, false
	}
	sec, frac := math.Modf(n)
	return time.Unix(int64(sec), int64(math.Round(frac*1e9))), true
}

func evaluateClaimTimes(claims *tokenClaims, now time.Time, skew time.Duration) (time.Time, error) {
	exp, ok := timeClaim(claims.Expires)
	if !ok {
		return time.Time{}, ErrInvalid
	}
	iat, ok := timeClaim(claims.Issued)
	if !ok || iat.Unix() <= 0 || now.Add(skew).Before(iat) {
		return time.Time{}, ErrInvalid
	}
	if claims.NotBefore != nil {
		nbf, ok := timeClaim(claims.NotBefore)
		if !ok || now.Add(skew).Before(nbf) {
			return time.Time{}, ErrInvalid
		}
	}
	if !now.Before(exp.Add(skew)) {
		return time.Time{}, ErrExpired
	}
	return exp, nil
}
