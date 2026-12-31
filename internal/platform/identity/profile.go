package identity

import (
	"log/slog"
	"slices"
	"strings"
	"time"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

type BearerConfig struct {
	TrustSource `yaml:",inline"`
	Profile     `yaml:",inline"`
}

func (c BearerConfig) Validate() error {
	if err := c.TrustSource.Validate(); err != nil {
		return err
	}
	return c.Profile.Validate()
}

type Profile struct {
	ClientID string `yaml:"ClientID"`
	Audience string `yaml:"Audience"`
}

func (p Profile) Validate() error {
	if !strict.CleanTrimmed(p.ClientID) {
		return ErrConfig.Field("ClientID", configerr.Invalid)
	}
	if !strict.CleanTrimmed(p.Audience) {
		return ErrConfig.Field("Audience", configerr.Invalid)
	}
	return nil
}

type DelegatedProfile struct {
	DelegatorClientID string `yaml:"DelegatorClientID"`
	Audience          string `yaml:"Audience"`
}

func (p DelegatedProfile) Validate() error {
	if !strict.CleanToken(p.DelegatorClientID) {
		return ErrConfig.Field("DelegatorClientID", configerr.Invalid)
	}
	if !strict.CleanTrimmed(p.Audience) {
		return ErrConfig.Field("Audience", configerr.Invalid)
	}
	return nil
}

type Access struct {
	Issuer    string
	Subject   string
	ClientID  string
	SID       string
	Scope     string
	ExpiresAt time.Time
}

func (Access) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func ValidScope(scope string) bool {
	return scope != "" && !strings.ContainsFunc(scope, func(ch rune) bool {
		return ch < '!' || ch > '~' || ch == '"' || ch == '\\'
	})
}

func (a Access) HasScope(scope string) bool {
	for s := range strings.SplitSeq(a.Scope, " ") {
		if scope != "" && s == scope {
			return true
		}
	}
	return false
}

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
