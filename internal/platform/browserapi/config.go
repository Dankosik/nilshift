package browserapi

import (
	"time"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	pgapi.Config `yaml:",inline"`
	Identity     struct {
		identity.TrustSource   `yaml:",inline"`
		identity.Profile       `yaml:",inline"`
		Origin                 string        `yaml:"Origin"`
		Scope                  string        `yaml:"Scope"`
		ClientSecretFile       string        `yaml:"ClientSecretFile"`
		CookieKeyFile          string        `yaml:"CookieKeyFile"`
		PreviousCookieKeyFiles []string      `yaml:"PreviousCookieKeyFiles"`
		AttemptTTL             time.Duration `yaml:"AttemptTTL"`
		IdleTTL                time.Duration `yaml:"IdleTTL"`
		AbsoluteTTL            time.Duration `yaml:"AbsoluteTTL"`
		TokenTimeout           time.Duration `yaml:"TokenTimeout"`
	} `yaml:"Identity"`
}

func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if c.Identity.JWKSURL != "" {
		return identity.ErrConfig.Field("JWKSURL", configerr.Conflict)
	}
	return c.Identity.TrustSource.Validate()
}

func (c Config) loadSessionConfig() (browser.Config, error) {
	src := c.Identity
	secret, err := secretfile.Read(src.ClientSecretFile)
	if err != nil {
		return browser.Config{}, identity.ErrConfig.Field("ClientSecretFile", configerr.FileReason(err, secretfile.ErrInvalid))
	}
	key, reason := cookieKey(src.CookieKeyFile)
	if reason != "" {
		return browser.Config{}, identity.ErrConfig.Field("CookieKeyFile", reason)
	}
	cfg := browser.Config{
		Origin: src.Origin, ClientID: src.ClientID, Audience: src.Audience, Scope: src.Scope,
		ClientSecret: secret, CookieKey: key, AttemptTTL: src.AttemptTTL, IdleTTL: src.IdleTTL,
		AbsoluteTTL: src.AbsoluteTTL, TokenTimeout: src.TokenTimeout,
	}
	for _, path := range src.PreviousCookieKeyFiles {
		previous, reason := cookieKey(path)
		if reason != "" {
			return browser.Config{}, identity.ErrConfig.Field("PreviousCookieKeyFiles", reason)
		}
		cfg.PreviousCookieKeys = append(cfg.PreviousCookieKeys, previous)
	}
	return cfg, cfg.Validate()
}

func cookieKey(path string) ([]byte, configerr.Reason) {
	key, err := regfile.Read(path, browser.CookieKeyBytes)
	if err != nil {
		return nil, configerr.FileReason(err, regfile.ErrTooLarge)
	}
	if len(key) != browser.CookieKeyBytes {
		return nil, configerr.Invalid
	}
	return key, ""
}
