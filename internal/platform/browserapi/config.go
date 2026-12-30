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

type IdentityConfig struct {
	identity.TrustSource    `yaml:",inline"`
	browser.SessionSettings `yaml:",inline"`
	ClientSecretFile        string   `yaml:"ClientSecretFile"`
	CookieKeyFile           string   `yaml:"CookieKeyFile"`
	PreviousCookieKeyFiles  []string `yaml:"PreviousCookieKeyFiles"`
}

func (i IdentityConfig) Validate() error {
	if err := i.TrustSource.Validate(); err != nil {
		return err
	}
	return i.SessionSettings.Validate()
}

type Config struct {
	pgapi.Config `yaml:",inline"`
	Identity     IdentityConfig `yaml:"Identity"`
}

func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	return c.Identity.Validate()
}

func (c Config) loadSessionConfig() (browser.Config, error) {
	src := c.Identity
	secret, err := secretfile.Read(src.ClientSecretFile)
	if err != nil {
		return browser.Config{}, identity.ErrConfig.File("ClientSecretFile", err, secretfile.ErrInvalid)
	}
	key, err := cookieKey(src.CookieKeyFile)
	if err != nil {
		return browser.Config{}, identity.ErrConfig.File("CookieKeyFile", err, configerr.ErrInvalid)
	}
	cfg := browser.Config{
		SessionSettings: src.SessionSettings,
		ClientSecret:    secret,
		CookieKey:       key,
	}
	for _, path := range src.PreviousCookieKeyFiles {
		previous, err := cookieKey(path)
		if err != nil {
			return browser.Config{}, identity.ErrConfig.File("PreviousCookieKeyFiles", err, configerr.ErrInvalid)
		}
		cfg.PreviousCookieKeys = append(cfg.PreviousCookieKeys, previous)
	}
	if err := cfg.Validate(); err != nil {
		return browser.Config{}, err
	}
	return cfg, nil
}

func cookieKey(path string) ([]byte, error) {
	key, err := regfile.Read(path, browser.CookieKeyBytes)
	if err == nil && len(key) != browser.CookieKeyBytes {
		return nil, configerr.ErrInvalid
	}
	return key, err
}
