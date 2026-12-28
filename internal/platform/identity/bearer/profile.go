package identity

import (
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode"

	"example.com/backend/internal/platform/service/configerr"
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
	if !validName(p.ClientID) {
		return ErrConfig.Field("ClientID", configerr.Invalid)
	}
	if !validName(p.Audience) {
		return ErrConfig.Field("Audience", configerr.Invalid)
	}
	return nil
}

type DelegatedProfile struct {
	DelegatorClientID string `yaml:"DelegatorClientID"`
	Audience          string `yaml:"Audience"`
}

func (p DelegatedProfile) Validate() error {
	if !ValidStrictName(p.DelegatorClientID) {
		return ErrConfig.Field("DelegatorClientID", configerr.Invalid)
	}
	if !validName(p.Audience) {
		return ErrConfig.Field("Audience", configerr.Invalid)
	}
	return nil
}

func validName(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) == -1
}

func ValidStrictName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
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
	for _, ch := range scope {
		if ch < '!' || ch > '~' || ch == '"' || ch == '\\' {
			return false
		}
	}
	return scope != ""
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
