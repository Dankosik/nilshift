package identity

import (
	"log/slog"
	"slices"
	"strings"
	"time"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

// BearerConfig combines an OIDC TrustSource with an RFC 9068 bearer access Profile.
type BearerConfig struct {
	TrustSource `yaml:",inline"`
	Profile     `yaml:",inline"`
}

// Validate checks both TrustSource and Profile settings.
func (c BearerConfig) Validate() error {
	if err := c.TrustSource.Validate(); err != nil {
		return err
	}
	return c.Profile.Validate()
}

// Profile identifies the expected client_id and single audience for direct
// RFC 9068 bearer access token verification.
type Profile struct {
	// ClientID must exactly match the token's client_id (and optional azp) claim.
	ClientID string `yaml:"ClientID"`
	// Audience must be the sole entry in the token's aud claim.
	Audience string `yaml:"Audience"`
}

// Validate checks that ClientID and Audience are non-empty trimmed strings without control characters.
func (p Profile) Validate() error {
	if !strict.CleanTrimmed(p.ClientID) {
		return ErrConfig.Field("ClientID", configerr.Invalid)
	}
	if !strict.CleanTrimmed(p.Audience) {
		return ErrConfig.Field("Audience", configerr.Invalid)
	}
	return nil
}

// DelegatedProfile identifies the expected delegating client and single
// audience for delegated RFC 9068 access tokens.
type DelegatedProfile struct {
	// DelegatorClientID must match the token's client_id and required azp claims.
	DelegatorClientID string `yaml:"DelegatorClientID"`
	// Audience must be the sole entry in the token's aud claim.
	Audience string `yaml:"Audience"`
}

// Validate checks DelegatorClientID and Audience.
func (p DelegatedProfile) Validate() error {
	if !strict.CleanToken(p.DelegatorClientID) {
		return ErrConfig.Field("DelegatorClientID", configerr.Invalid)
	}
	if !strict.CleanTrimmed(p.Audience) {
		return ErrConfig.Field("Audience", configerr.Invalid)
	}
	return nil
}

// Access holds the verified claims extracted from an RFC 9068 access token.
type Access struct {
	Issuer    string
	Subject   string
	ClientID  string
	SID       string
	Scope     string
	ExpiresAt time.Time
}

// LogValue redacts Access from structured logs.
func (Access) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// ValidScope reports whether scope is a non-empty RFC 6749 scope-token
// (printable ASCII excluding spaces, double quotes, and backslashes).
func ValidScope(scope string) bool {
	return scope != "" && !strings.ContainsFunc(scope, func(ch rune) bool {
		return ch < '!' || ch > '~' || ch == '"' || ch == '\\'
	})
}

// HasScope reports whether a.Scope contains the exact space-delimited scope token.
func (a Access) HasScope(scope string) bool {
	if scope == "" {
		return false
	}
	for s := range strings.SplitSeq(a.Scope, " ") {
		if s == scope {
			return true
		}
	}
	return false
}

// HasAllScopes reports whether required is non-empty and every listed scope is
// present in a.Scope.
func (a Access) HasAllScopes(required []string) bool {
	if len(required) == 0 {
		return false
	}
	for _, scope := range required {
		if !a.HasScope(scope) {
			return false
		}
	}
	return true
}

// HasExactScopes reports whether a.Scope contains every scope in want and no
// additional scopes (returns false when want is empty).
func (a Access) HasExactScopes(want []string) bool {
	if !a.HasAllScopes(want) {
		return false
	}
	for scope := range strings.SplitSeq(a.Scope, " ") {
		if !slices.Contains(want, scope) {
			return false
		}
	}
	return true
}
