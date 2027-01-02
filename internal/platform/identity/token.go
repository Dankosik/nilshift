package identity

import (
	"context"
	"strings"

	"example.com/backend/internal/platform/service/strict"
)

// Access verifies raw as an RFC 9068 single-audience access JWT
// (typ at+jwt or application/at+jwt, exact iss, single aud == p.Audience,
// client_id == p.ClientID, required sub and jti, valid scopes, and valid
// iat/nbf/exp within ClockSkew). Returns ErrUnavailable if t is uninitialized,
// closed, or lacks valid keys; ErrExpired on expiry; or ErrInvalid otherwise.
func (t *Trust) Access(ctx context.Context, raw string, p Profile) (Access, error) {
	if !t.initialized() {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	claims, err := t.verifyClaims(ctx, raw, accessJWTType, p.Audience)
	if err != nil {
		return Access{}, err
	}
	return t.access(claims, p.ClientID)
}

// DelegatedAccess verifies raw as an RFC 9068 single-audience delegated access
// JWT. In addition to Access checks against p.Audience and p.DelegatorClientID,
// both sid and azp claims are required (with azp == p.DelegatorClientID).
func (t *Trust) DelegatedAccess(ctx context.Context, raw string, p DelegatedProfile) (Access, error) {
	if !t.initialized() {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	claims, err := t.verifyClaims(ctx, raw, accessJWTType, p.Audience)
	if err != nil {
		return Access{}, err
	}
	if claims.SessionID == nil || claims.AuthorizedParty == nil {
		return Access{}, ErrInvalid
	}
	return t.access(claims, p.DelegatorClientID)
}

func (t *Trust) access(claims *tokenClaims, clientID string) (Access, error) {
	sub, ok := stringClaim(claims.Subject)
	if !ok || !strict.CleanTrimmed(sub) {
		return Access{}, ErrInvalid
	}
	jti, ok := stringClaim(claims.TokenID)
	if !ok || !strict.CleanTrimmed(jti) {
		return Access{}, ErrInvalid
	}
	if cid, ok := stringClaim(claims.ClientID); !ok || cid != clientID {
		return Access{}, ErrInvalid
	}
	sid, ok := optionalStringClaim(claims.SessionID, strict.CleanTrimmed)
	if !ok {
		return Access{}, ErrInvalid
	}
	if _, ok := optionalStringClaim(claims.AuthorizedParty, func(azp string) bool { return azp == clientID }); !ok {
		return Access{}, ErrInvalid
	}
	scope, ok := optionalStringClaim(claims.Scope, validScopeList)
	if !ok {
		return Access{}, ErrInvalid
	}
	exp, err := claims.validateTimes(t.cfg.Now(), t.cfg.ClockSkew)
	if err != nil {
		return Access{}, err
	}
	return Access{
		Issuer:    t.cfg.Issuer,
		Subject:   sub,
		ClientID:  clientID,
		SID:       sid,
		Scope:     scope,
		ExpiresAt: exp,
	}, nil
}

func validScopeList(scope string) bool {
	for s := range strings.SplitSeq(scope, " ") {
		if !ValidScope(s) {
			return false
		}
	}
	return true
}
