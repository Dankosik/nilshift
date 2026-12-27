package identity

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"
	"strings"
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
	seconds := string(raw)
	if strings.ContainsAny(seconds, "eE") {
		n, err := strconv.ParseFloat(seconds, 64)
		if err != nil {
			return time.Time{}, false
		}
		seconds = strconv.FormatFloat(n, 'f', -1, 64)
	}
	offset, err := time.ParseDuration(seconds + "s")
	return time.Unix(0, int64(offset)), err == nil
}

func evaluateClaimTimes(claims *tokenClaims, now time.Time, skew time.Duration) (time.Time, error) {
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
