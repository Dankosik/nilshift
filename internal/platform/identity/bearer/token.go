package identity

import (
	"context"
	"strings"
)

func (t *Trust) Access(ctx context.Context, raw string, p Profile) (Access, error) {
	if !t.initialized() {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	return t.access(ctx, raw, p.ClientID, p.Audience, false)
}

func (t *Trust) DelegatedAccess(ctx context.Context, raw string, p DelegatedProfile) (Access, error) {
	if !t.initialized() {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	return t.access(ctx, raw, p.DelegatorClientID, p.Audience, true)
}

func (t *Trust) access(ctx context.Context, raw, clientID, audience string, delegated bool) (Access, error) {
	payload, err := t.verifyJWS(ctx, raw, accessJWTType)
	if err != nil {
		return Access{}, err
	}
	claims, ok := decodeBoundClaims(payload, t.cfg.Issuer, audience)
	if !ok {
		return Access{}, ErrInvalid
	}
	now := t.cfg.Now()
	sub := stringClaim(claims.Subject)
	if !validName(sub) || !validName(stringClaim(claims.TokenID)) || stringClaim(claims.ClientID) != clientID {
		return Access{}, ErrInvalid
	}
	sid := stringClaim(claims.SessionID)
	if (delegated || claims.SessionID != nil) && !validName(sid) {
		return Access{}, ErrInvalid
	}
	if (delegated || claims.AuthorizedParty != nil) && stringClaim(claims.AuthorizedParty) != clientID {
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
	exp, err := evaluateClaimTimes(claims, now, t.cfg.ClockSkew)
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
