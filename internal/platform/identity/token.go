package identity

import (
	"context"
	"strings"

	"example.com/backend/internal/platform/service/strict"
)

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
