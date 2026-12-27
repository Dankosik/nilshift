package browserapi

import (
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
		identity.TrustSource    `yaml:",inline"`
		browser.SessionSettings `yaml:",inline"`
		ClientSecretFile        string   `yaml:"ClientSecretFile"`
		CookieKeyFile           string   `yaml:"CookieKeyFile"`
		PreviousCookieKeyFiles  []string `yaml:"PreviousCookieKeyFiles"`
	} `yaml:"Identity"`
}

func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	trustSource := c.Identity.TrustSource
	if trustSource.JWKSURL != "" {
		return identity.ErrConfig.Field("JWKSURL", configerr.Conflict)
	}
	return trustSource.Validate()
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
		SessionSettings: src.SessionSettings,
		ClientSecret:    secret,
		CookieKey:       key,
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
