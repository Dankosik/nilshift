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
	now := t.cfg.Now()
	sub := stringClaim(claims.Subject)
	if !strict.CleanTrimmed(sub) || !strict.CleanTrimmed(stringClaim(claims.TokenID)) || stringClaim(claims.ClientID) != clientID {
		return Access{}, ErrInvalid
	}
	sid := stringClaim(claims.SessionID)
	if claims.SessionID != nil && !strict.CleanTrimmed(sid) {
		return Access{}, ErrInvalid
	}
	if claims.AuthorizedParty != nil && stringClaim(claims.AuthorizedParty) != clientID {
		return Access{}, ErrInvalid
	}
	scope := stringClaim(claims.Scope)
	if claims.Scope != nil {
		for s := range strings.SplitSeq(scope, " ") {
			if !ValidScope(s) {
				return Access{}, ErrInvalid
			}
		}
	}
	exp, err := claims.validateTimes(now, t.cfg.ClockSkew)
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
